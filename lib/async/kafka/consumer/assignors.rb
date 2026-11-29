# frozen_string_literal: true

require_relative "../errors"

module Async
  module Kafka
    class Consumer
      # Partition assignors for the group leader. Both are ports of Kafka's RangeAssignor / RoundRobinAssignor
      # (4.0.0, without rack awareness) and give the same result for the same members and partition counts.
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

        BUILTIN = {range: Range, roundrobin: RoundRobin}.freeze

        # :range / :roundrobin (or their names as Strings) become instances; objects must answer #name and #assign.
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
