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
      # entry for every member; a partition may go to at most one member. The leader calls it only for the protocol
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

        # Per topic, the sorted subscribers get consecutive ranges of partitions; the first `n % m` of them get one
        # extra.
        class Range
          def name = "range"

          def assign(members, partitions)
            result = members.to_h {|m| [m.member_id, []]}
            by_topic = Hash.new {|h, k| h[k] = []}
            members.each {|m| m.topics.uniq.each {|topic| by_topic[topic] << m}}
            by_topic.keys.sort.each do |topic|
              count = partitions[topic] or next
              subscribers = Assignors.sort_members(by_topic[topic])
              per, extra = count.divmod(subscribers.size)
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
        # The cooperative variant (cooperative-sticky, KIP-429) is not built.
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

          def assign(members, partitions)
            result = members.to_h {|m| [m.member_id, []]}
            members = members.sort_by(&:member_id)
            return result if members.empty?
            subscribed = members.to_h {|m| [m.member_id, m.topics.to_set]}
            all = members.flat_map(&:topics).uniq.sort.flat_map do |topic|
              count = partitions[topic] or next []
              Array.new(count) {|i| TopicPartition.new(topic, i)}
            end
            owned = retained_claims(members, all.to_set, subscribed)
            load = members.to_h {|m| [m.member_id, owned.fetch(m.member_id, [])]}
            taken = load.values.sum([]).to_set # (not flatten: a TopicPartition answers to_ary)
            all.each do |tp|
              next if taken.include?(tp)
              eligible = members.select {|m| subscribed[m.member_id].include?(tp.topic)}
              next if eligible.empty?
              target = eligible.min_by {|m| [load[m.member_id].size, m.member_id]}
              load[target.member_id] += [tp]
            end
            rebalance(members.map(&:member_id), load, subscribed)
            load.each {|id, tps| result[id] = tps.sort_by {|tp| [tp.topic, tp.partition]}}
            result
          end

          private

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
          def rebalance(ids, load, subscribed)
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
                tp = load[from].reverse_each.find {|candidate| subscribed[to].include?(candidate.topic)} or next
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

        BUILTIN = {range: Range, roundrobin: RoundRobin, sticky: Sticky}.freeze

        # `:range` / `:roundrobin` / `:sticky` (or their names as Strings) become instances; objects must answer #name and #assign.
        def self.resolve(spec)
          case spec
          when Symbol, String
            klass = BUILTIN[spec.to_sym] or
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
