# frozen_string_literal: true

require_relative "messages/consumer_protocol_subscription"
require_relative "messages/consumer_protocol_assignment"

module Async
  module Kafka
    module Protocol
      # The opaque blobs of the "consumer" group protocol: a member's subscription goes into JoinGroup, the leader's
      # assignment for it comes back from SyncGroup. Both are an int16 version followed by the generated
      # ConsumerProtocolSubscription / ConsumerProtocolAssignment body, like Kafka's ConsumerProtocol.java.
      #
      # We write version 0 (eager rebalancing needs neither owned partitions nor a generation), or 3 when the
      # consumer has a `client_rack` (the rack travels in the subscription), except for the sticky assignor, which
      # writes version 2 (3 with a rack) with the owned partitions and the generation. Java members write
      # 1-3; decoding accepts any version, and one newer than we know is read as the newest we know (so do the
      # Java readers).
      module ConsumerProtocol
        Subscription = Data.define(:topics, :user_data, :owned_partitions, :generation_id, :rack_id)
        Assignment = Data.define(:partitions, :user_data)

        SUBSCRIPTION = Messages::ConsumerProtocolSubscription
        ASSIGNMENT = Messages::ConsumerProtocolAssignment
        HIGHEST_VERSION = 3

        module_function

        # `owned_partitions` ([[topic, partition], ...] or TopicPartitions) and `generation_id` are only written from
        # version 1 and 2 on; version 0 leaves them out. `rack_id` needs version 3 (KIP-392: the member's rack, which
        # rack-aware assignors may use).
        def encode_subscription(topics, user_data: nil, version: 0, rack_id: nil, owned_partitions: [], generation_id: -1)
          version = [version, 3].max if rack_id
          owned = owned_partitions.map(&:to_ary).group_by(&:first).map do |topic, tps|
            SUBSCRIPTION::TopicPartition.new(topic: topic, partitions: tps.map(&:last))
          end
          body = SUBSCRIPTION.new(topics: topics.to_a, user_data: user_data, rack_id: rack_id, owned_partitions: owned,
            generation_id: generation_id)
          [version].pack("s>") + body.encode(version)
        end

        # -> Subscription (owned_partitions is [[topic, partition], ...]; empty before version 1)
        def decode_subscription(bytes)
          version, decoder = open_blob(bytes, "subscription")
          message = SUBSCRIPTION.decode(decoder, [version, HIGHEST_VERSION].min)
          owned = message.owned_partitions.flat_map {|e| e.partitions.map {|p| [e.topic, p]}}
          Subscription.new(topics: message.topics, user_data: message.user_data, owned_partitions: owned,
            generation_id: message.generation_id, rack_id: message.rack_id)
        end

        # `partitions` is [[topic, partition], ...] (or anything whose elements answer to_ary, such as TopicPartition)
        def encode_assignment(partitions, user_data: nil, version: 0)
          entries = partitions.map(&:to_ary).group_by(&:first).map do |topic, tps|
            ASSIGNMENT::TopicPartition.new(topic: topic, partitions: tps.map(&:last))
          end
          body = ASSIGNMENT.new(assigned_partitions: entries, user_data: user_data)
          [version].pack("s>") + body.encode(version)
        end

        # -> Assignment. Empty input (a member that was given nothing) is an empty assignment.
        def decode_assignment(bytes)
          return Assignment.new(partitions: [], user_data: nil) if bytes.nil? || bytes.empty?
          version, decoder = open_blob(bytes, "assignment")
          message = ASSIGNMENT.decode(decoder, [version, HIGHEST_VERSION].min)
          partitions = message.assigned_partitions.flat_map {|e| e.partitions.map {|p| [e.topic, p]}}
          Assignment.new(partitions: partitions, user_data: message.user_data)
        end

        def open_blob(bytes, what)
          raise DecodeError, "consumer protocol #{what} is #{bytes.bytesize} bytes, too short for a version" if
            bytes.bytesize < 2
          version = bytes.unpack1("s>")
          raise DecodeError, "consumer protocol #{what} has a negative version #{version}" if version.negative?
          [version, Decoder.new(bytes.byteslice(2..))]
        end
        private_class_method :open_blob
      end
    end
  end
end
