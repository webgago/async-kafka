# frozen_string_literal: true

require_relative "../errors"

module Async
  module Kafka
    class Consumer
      # Partition assignors for the group leader. Range and RoundRobin are ports of Kafka's RangeAssignor /
      # RoundRobinAssignor (4.0.0, without rack awareness) and give the same result for the same members and partition
      # counts; Sticky follows StickyAssignor.
      #
      # A custom assignor is any object with
      #   #name                          -> the protocol name members advertise ("range", "my-assignor", ...)
      #   #assign(members, partitions)   -> {member_id => [TopicPartition, ...]}
      # (["topic", 0] pairs are accepted too) where `members` is an Array of Assignors::Member (every member of the
      # group, with its subscription) and `partitions` is {topic => partition count} for the subscribed topics that exist. The result must have an
      # entry for every member; a partition may go to at most one member. An assignor whose #assign also accepts the
      # keyword `partition_racks:` ({TopicPartition => [rack, ...]}, the racks holding a replica) is given it, but only
      # when some member has a rack and some replica rack is known; others are called with two arguments (see
      # Assignors.call). The leader calls it only for the protocol
      # the broker chose, and only the leader needs it to behave: followers just receive what it decided.
      module Assignors
        # `user_data` is the subscription's opaque bytes (for custom assignors); `owned_partitions` (an Array of
        # TopicPartition) and `generation_id` are only known for members that speak consumer protocol v1+ (Java).
        Member = Data.define(:member_id, :group_instance_id, :topics, :user_data, :owned_partitions, :generation_id,
          :rack_id) do
          def initialize(member_id:, topics:, group_instance_id: nil, user_data: nil, owned_partitions: [],
            generation_id: -1, rack_id: nil)
            super
          end
        end

        # Static members sort before dynamic ones, by instance id; dynamic members by member id.
        # (AbstractPartitionAssignor.MemberInfo#compareTo)
        def self.sort_members(members)
          members.sort do |a, b|
            if a.group_instance_id && b.group_instance_id then a.group_instance_id <=> b.group_instance_id
            elsif a.group_instance_id then -1
            elsif b.group_instance_id then 1
            else a.member_id <=> b.member_id
            end
          end
        end


        # Whether `assignor.assign` takes the optional `partition_racks:` keyword (explicitly or via **opts).
        def self.accepts_partition_racks?(assignor)
          assignor.method(:assign).parameters.any? do |kind, name|
            kind == :keyrest || (%i[key keyreq].include?(kind) && name == :partition_racks)
          end
        rescue NameError
          false
        end

        # Calls #assign, passing `partition_racks` only to assignors that accept it and only when it is usable
        # (some member has a rack and some partition has a known replica rack).
        def self.call(assignor, members, partitions, partition_racks)
          if rack_aware?(members, partition_racks) && accepts_partition_racks?(assignor)
            assignor.assign(members, partitions, partition_racks: partition_racks)
          else
            assignor.assign(members, partitions)
          end
        end

        def self.rack_aware?(members, partition_racks)
          !partition_racks.nil? && partition_racks.each_value.any? {|racks| !racks.empty?} &&
            members.any? {|m| m.rack_id && !m.rack_id.empty?}
        end

        # Spreads `partitions` (Array of TopicPartition, in the order to prefer) over members with fixed `quota`s so
        # that as many as possible land on a member whose rack holds a replica (maximum bipartite matching, with
        # augmenting paths), then fills the remaining quota in order. -> {member_id => [TopicPartition]}.
        # `members` are in the order that breaks ties; `quota` is {member_id => Integer}.
        def self.match_racks(members, partitions, quota, partition_racks)
          placed = members.to_h {|m| [m.member_id, []]}
          candidates = partitions.to_h do |tp|
            racks = partition_racks[tp] || []
            [tp, members.select {|m| m.rack_id && racks.include?(m.rack_id)}.map(&:member_id)]
          end
          owner = {}
          try = lambda do |tp, seen|
            candidates[tp].each do |id|
              next if seen.include?(id)
              seen << id
              if placed[id].size < quota[id]
                placed[id] << tp
                owner[tp] = id
                return true
              end
              placed[id].dup.each do |other|
                next unless try.call(other, seen)
                placed[id].delete(other)
                placed[id] << tp
                owner[tp] = id
                return true
              end
            end
            false
          end
          partitions.each {|tp| try.call(tp, Set.new) if candidates[tp].any?}
          rest = partitions.reject {|tp| owner.key?(tp)}
          members.each do |m|
            while placed[m.member_id].size < quota[m.member_id] && !rest.empty?
              placed[m.member_id] << rest.shift
            end
          end
          placed.each_value {|tps| tps.sort_by!(&:partition)}
          placed
        end

        # Per topic, the sorted subscribers get consecutive ranges of partitions; the first `n % m` of them get one
        # extra.
        #
        # Rack aware (KIP-881, when `partition_racks:` is given): each member gets the same number of partitions of a
        # topic as above, but which ones is chosen to put as many as possible on a member whose rack holds a replica.
        # The ranges are then no longer consecutive. Topics without any known replica rack keep the plain ranges.
        class Range
          def name = "range"

          def assign(members, partitions, partition_racks: nil)
            racks = Assignors.rack_aware?(members, partition_racks)
            result = members.to_h {|m| [m.member_id, []]}
            by_topic = Hash.new {|h, k| h[k] = []}
            members.each {|m| m.topics.uniq.each {|topic| by_topic[topic] << m}}
            by_topic.keys.sort.each do |topic|
              count = partitions[topic] or next
              subscribers = Assignors.sort_members(by_topic[topic])
              per, extra = count.divmod(subscribers.size)
              if racks && subscribers.any?(&:rack_id) && (0...count).any? {|i| !(partition_racks[TopicPartition.new(topic, i)] || []).empty?}
                quota = subscribers.each_with_index.to_h {|m, i| [m.member_id, per + (i < extra ? 1 : 0)]}
                tps = Array.new(count) {|i| TopicPartition.new(topic, i)}
                Assignors.match_racks(subscribers, tps, quota, partition_racks).each {|id, list| result[id].concat(list)}
                next
              end
              subscribers.each_with_index do |member, i|
                start = per * i + [i, extra].min
                length = per + (i < extra ? 1 : 0)
                length.times {|k| result[member.member_id] << TopicPartition.new(topic, start + k)}
              end
            end
            result
          end
        end

        # All partitions of all subscribed topics (topics sorted, partitions ascending) are dealt one by one to the
        # sorted members in turn, skipping members that do not subscribe to the partition's topic.
        class RoundRobin
          def name = "roundrobin"

          def assign(members, partitions)
            result = members.to_h {|m| [m.member_id, []]}
            ring = Assignors.sort_members(members)
            return result if ring.empty?
            topics = members.flat_map(&:topics).uniq.sort
            cursor = 0
            topics.each do |topic|
              count = partitions[topic] or next
              count.times do |partition|
                cursor += 1 until ring[cursor % ring.size].topics.include?(topic)
                result[ring[cursor % ring.size].member_id] << TopicPartition.new(topic, partition)
                cursor += 1
              end
            end
            result
          end
        end

        # Follows Kafka's StickyAssignor (same protocol name "sticky", eager rebalancing): partitions stay with the
        # member that owned them at the previous rebalance as long as that is still valid, and the counts are then
        # evened out with as few moves as possible.
        #
        # A member's previous partitions come from the owned partitions of its v1+ subscription or, when there are
        # none, from the Java StickyAssignor user data (previous assignment plus generation): an eager member has
        # given its partitions up before it joins, so that is where Java members keep them. A claim is dropped when
        # the member no longer subscribes to the topic or the partition is gone. When several members claim one
        # partition, the highest generation keeps it (equal generations: the smallest member id).
        #
        # Unowned partitions then go one by one (topics sorted, partitions ascending) to the least loaded member that
        # subscribes to the topic (ties: smallest member id). Finally partitions move from loaded members to members
        # with at least two fewer, directly or along a chain of members, until none can. So counts differ by at most
        # one wherever the subscriptions allow it. The result is deterministic.
        #
        # Members using this assignor advertise their last assignment and generation (#subscription_metadata).
        #
        # Rack aware (KIP-881, when `partition_racks:` is given): balance and stickiness still come first. Only the
        # choices that are free otherwise follow the racks: of the least loaded members an unowned partition goes to
        # one whose rack holds a replica, a partition moved to even out counts is one the receiver's rack holds, and
        # finally partitions that were not kept (none of the retained claims) are swapped between members when that
        # lets both land on a replica rack.
        # The cooperative variant is CooperativeSticky (KIP-429).
        class Sticky
          SUBSCRIPTION_VERSION = 2

          def name = "sticky"

          # The subscription blob a member sends under this protocol name.
          def subscription_metadata(topics, owned:, generation:, rack_id: nil)
            owned = owned.map {|tp| TopicPartition.wrap(tp)}
            Protocol::ConsumerProtocol.encode_subscription(topics, user_data: self.class.encode_user_data(owned, generation),
              version: SUBSCRIPTION_VERSION, owned_partitions: owned, generation_id: generation, rack_id: rack_id)
          end

          # Java's STICKY_ASSIGNOR_USER_DATA_V1: previous assignment (topic, partitions) and generation.
          def self.encode_user_data(partitions, generation)
            by_topic = partitions.group_by(&:topic)
            out = [by_topic.size].pack("l>")
            by_topic.each do |topic, tps|
              out << [topic.bytesize].pack("s>") << topic.b << [tps.size].pack("l>") << tps.map(&:partition).pack("l>*")
            end
            out << [generation].pack("l>")
          end

          # -> [Array of TopicPartition, generation]; [[], -1] for nothing or bytes that cannot be read.
          def self.decode_user_data(bytes)
            return [[], -1] if bytes.nil? || bytes.empty?
            pos = 0
            take = lambda do |len|
              raise ArgumentError, "short" if len.negative? || pos + len > bytes.bytesize
              bytes.byteslice(pos, len).tap { pos += len }
            end
            partitions = []
            take.call(4).unpack1("l>").times do
              topic = take.call(take.call(2).unpack1("s>")).force_encoding(Encoding::UTF_8)
              take.call(4).unpack1("l>").times {partitions << TopicPartition.new(topic, take.call(4).unpack1("l>"))}
            end
            generation = (pos + 4 <= bytes.bytesize) ? take.call(4).unpack1("l>") : -1
            [partitions, generation]
          rescue ArgumentError, EncodingError
            [[], -1]
          end

          def assign(members, partitions, partition_racks: nil)
            result = members.to_h {|m| [m.member_id, []]}
            members = members.sort_by(&:member_id)
            return result if members.empty?
            @racks = Assignors.rack_aware?(members, partition_racks) ? partition_racks : nil
            @member_rack = members.to_h {|m| [m.member_id, m.rack_id]}
            subscribed = members.to_h {|m| [m.member_id, m.topics.to_set]}
            all = members.flat_map(&:topics).uniq.sort.flat_map do |topic|
              count = partitions[topic] or next []
              Array.new(count) {|i| TopicPartition.new(topic, i)}
            end
            owned = retained_claims(members, all.to_set, subscribed)
            load = members.to_h {|m| [m.member_id, owned.fetch(m.member_id, [])]}
            taken = load.values.sum([]).to_set # (not flatten: a TopicPartition answers to_ary)
            added = Set.new
            all.each do |tp|
              next if taken.include?(tp)
              eligible = members.select {|m| subscribed[m.member_id].include?(tp.topic)}
              next if eligible.empty?
              target = eligible.min_by {|m| [load[m.member_id].size, rack_miss(m.member_id, tp), m.member_id]}
              load[target.member_id] += [tp]
              added << tp
            end
            rebalance(members.map(&:member_id), load, subscribed, added)
            swap_for_racks(members.map(&:member_id), load, subscribed, added) if @racks
            load.each {|id, tps| result[id] = tps.sort_by {|tp| [tp.topic, tp.partition]}}
            result
          end

          private

          # 0 when the member's rack holds a replica of tp (or racks are not in play), 1 otherwise.
          def rack_miss(id, tp)
            return 0 unless @racks
            rack = @member_rack[id]
            rack && (@racks[tp] || []).include?(rack) ? 0 : 1
          end

          # Exchanges partitions that were not kept from the previous assignment between two members when that
          # raises the number of rack matches; counts stay as they are.
          def swap_for_racks(ids, load, subscribed, added)
            improved = true
            while improved
              improved = false
              ids.each do |a|
                ids.each do |b|
                  next unless a < b
                  # A swap can only help when p is off its rack at a or q is off its rack at b, so partitions
                  # that already sit on a replica rack are never scanned against each other.
                  mine = load[a].select {|x| added.include?(x) && subscribed[b].include?(x.topic)}
                  theirs = load[b].select {|x| added.include?(x) && subscribed[a].include?(x.topic)}
                  bad_mine = mine.select {|x| rack_miss(a, x) > 0}
                  bad_theirs = theirs.select {|x| rack_miss(b, x) > 0}
                  next if bad_mine.empty? && bad_theirs.empty?
                  pairs = bad_mine.product(theirs).lazy + mine.product(bad_theirs).lazy
                  p, q = pairs.find {|x, y| rack_miss(a, y) + rack_miss(b, x) < rack_miss(a, x) + rack_miss(b, y)}
                  if q
                    load[a] = (load[a] - [p] + [q]).sort_by {|x| [x.topic, x.partition]}
                    load[b] = (load[b] - [q] + [p]).sort_by {|x| [x.topic, x.partition]}
                    improved = true
                  end
                end
              end
            end
          end

          def previous_assignment(member)
            unless member.owned_partitions.empty?
              return [member.owned_partitions.map {|tp| TopicPartition.wrap(tp)}, member.generation_id]
            end
            self.class.decode_user_data(member.user_data)
          end

          # {member_id => [TopicPartition]}: the valid claims, one owner per partition.
          def retained_claims(members, existing, subscribed)
            claims = Hash.new {|h, k| h[k] = []}
            members.each do |m|
              tps, generation = previous_assignment(m)
              tps.uniq.each do |tp|
                next unless existing.include?(tp) && subscribed[m.member_id].include?(tp.topic)
                claims[tp] << [generation, m.member_id]
              end
            end
            owned = Hash.new {|h, k| h[k] = []}
            claims.each do |tp, list|
              _generation, id = list.min_by {|gen, member_id| [-gen, member_id]}
              owned[id] << tp
            end
            owned.each_value {|tps| tps.sort_by! {|tp| [tp.topic, tp.partition]}}
            owned
          end

          # Every round makes the cheapest available transfer: from a member to one with at least two fewer, or along
          # a chain of members (only the ends change count). The fewest moves win, across all donors, so a direct
          # transfer beats another donor's chain. The sum of squared counts shrinks, so it ends. A group whose counts
          # differ by at most one has no donor and costs nothing.
          def rebalance(ids, load, subscribed, added)
            loop do
              lightest = ids.map {|id| load[id].size}.min
              donors = ids.select {|id| load[id].size >= lightest + 2}.sort_by {|id| [-load[id].size, id]}
              best = nil
              donors.each do |donor|
                path = chain_to_light_member(donor, ids, load, subscribed)
                best = path if path && (best.nil? || path.size < best.size)
                break if best && best.size == 1
              end
              break unless best
              best.each do |from, to, tp|
                load[from] = load[from] - [tp]
                load[to] = (load[to] + [tp]).sort_by {|x| [x.topic, x.partition]}
                added << tp
              end
            end
          end

          # Breadth first over "X can hand a partition to Y": [[from, to, partition], ...] ending at a member with at
          # least two fewer partitions than the donor, or nil.
          def chain_to_light_member(donor, ids, load, subscribed)
            came_from = {donor => nil}
            queue = [donor]
            until queue.empty?
              from = queue.shift
              ids.each do |to|
                next if came_from.key?(to)
                movable = load[from].reverse_each.select {|candidate| subscribed[to].include?(candidate.topic)}
                tp = (@racks ? movable.min_by.with_index {|c, i| [rack_miss(to, c), i]} : movable.first) or next
                came_from[to] = [from, tp]
                if load[to].size <= load[donor].size - 2
                  path = []
                  node = to
                  while (step = came_from[node])
                    path.unshift([step[0], node, step[1]])
                    node = step[0]
                  end
                  return path
                end
                queue << to
              end
            end
            nil
          end
        end

        # KIP-429 cooperative (incremental) rebalancing: the same balanced, sticky assignment as Sticky, but a partition
        # never changes owner in the rebalance that takes it away from the old one. Where the sticky result would give
        # a partition to a member that did not own it while another member still owns it (per the owned partitions of
        # the subscriptions), that partition is left unassigned this time; its old owner revokes it (it is no longer in
        # its assignment), rejoins at once, and the follow-up rebalance assigns it. A partition whose owner is gone
        # (left the group, or sends no owned partitions: an eager member gives everything up before it joins) goes to
        # the new owner directly. This is Java's CooperativeStickyAssignor (same name, "cooperative-sticky"), so both
        # can share a group.
        #
        # Only members that keep their partitions across a rebalance (see Group::Member) may use it: Member runs the
        # cooperative protocol when every configured assignor answers `cooperative?` with true. Mixing it with an
        # eager assignor in `partition_assignors` therefore keeps the member eager, as in Java.
        class CooperativeSticky < Sticky
          def name = "cooperative-sticky"
          def cooperative? = true

          # Java sends only the generation as user data (the owned partitions travel in the subscription itself).
          def subscription_metadata(topics, owned:, generation:, rack_id: nil)
            owned = owned.map {|tp| TopicPartition.wrap(tp)}
            Protocol::ConsumerProtocol.encode_subscription(topics, user_data: self.class.encode_user_data([], generation),
              version: SUBSCRIPTION_VERSION, owned_partitions: owned, generation_id: generation, rack_id: rack_id)
          end

          def assign(members, partitions, partition_racks: nil)
            result = super
            transferring = partitions_transferring_ownership(members, result)
            return result if transferring.empty?
            result.each do |id, tps|
              result[id] = tps.reject {|tp| transferring[tp] == id}
            end
            result
          end

          private

          # {TopicPartition => receiving member id}: partitions that the assignment adds to one member and takes
          # away from another (both judged by the owned partitions each member claims, as in Java).
          def partitions_transferring_ownership(members, result)
            added = {}
            revoked = Set.new
            members.each do |m|
              owned = m.owned_partitions.map {|tp| TopicPartition.wrap(tp)}
              assigned = result.fetch(m.member_id) {[]}
              (assigned - owned).each {|tp| added[tp] = m.member_id}
              revoked.merge(owned - assigned)
            end
            added.select {|tp, _| revoked.include?(tp)}
          end
        end

        # Whether `assignor` runs the cooperative protocol: it answers #cooperative? with true.
        def self.cooperative?(assignor) = assignor.respond_to?(:cooperative?) && assignor.cooperative? == true

        BUILTIN = {range: Range, roundrobin: RoundRobin, sticky: Sticky, cooperative_sticky: CooperativeSticky}.freeze

        # `:range` / `:roundrobin` / `:sticky` / `:cooperative_sticky` (or their names as Strings, "cooperative-sticky"
        # too) become instances; objects must answer #name and #assign.
        def self.resolve(spec)
          case spec
          when Symbol, String
            klass = BUILTIN[spec.to_s.tr("-", "_").to_sym] or
              raise ConfigError, "unknown partition assignor #{spec.inspect} (built in: #{BUILTIN.keys.join(", ")}; " \
                "or pass an object with #name and #assign)"
            klass.new
          else
            unless spec.respond_to?(:name) && spec.respond_to?(:assign) && spec.name.is_a?(String) && !spec.name.empty?
              raise ConfigError, "a partition assignor must respond to #name (a String) and #assign(members, partitions)"
            end
            spec
          end
        end
      end
    end
  end
end
