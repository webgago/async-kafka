# frozen_string_literal: true

module Async
  module Kafka
    # One message inside a RecordBatch.
    #
    # When building a batch, `offset` and `timestamp` may be nil (the batch assigns consecutive offsets and
    # the current time). When decoding, both are absolute: the batch's base offset/timestamp plus the deltas.
    # `key` and `value` are binary Strings or nil; `headers` is an Array of [key, value] pairs where the key is a
    # UTF-8 String and the value a binary String or nil.
    Record = Data.define(:offset, :timestamp, :key, :value, :headers) do
      def initialize(key: nil, value: nil, headers: [], timestamp: nil, offset: nil)
        super(offset: offset, timestamp: timestamp, key: key, value: value, headers: headers)
      end
    end

    # Key of a record in a control batch (transaction marker).
    ControlRecord = Data.define(:offset, :timestamp, :version, :type) do
      def commit? = type == :commit
      def abort? = type == :abort
    end
  end
end
