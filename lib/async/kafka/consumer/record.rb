# frozen_string_literal: true

module Async
  module Kafka
    # One record handed out by Consumer#poll. `offset` is absolute; `timestamp` is milliseconds since the epoch
    # and `timestamp_type` is :create_time or :log_append_time. `key` and `value` are binary Strings or nil,
    # `headers` is an Array of [key, value] pairs (UTF-8 key, binary String or nil value), `leader_epoch` is the
    # partition leader epoch stored in the record's batch (-1 when unknown).
    ConsumerRecord = Data.define(:topic, :partition, :offset, :timestamp, :timestamp_type, :key, :value, :headers,
      :leader_epoch)
  end
end
