# frozen_string_literal: true

require_relative "protocol/errors"
require_relative "protocol/encoder"
require_relative "protocol/decoder"
require_relative "record_batch/crc32c"
require_relative "record_batch/compression"
require_relative "record_batch/record"

module Async
  module Kafka
    # Kafka RecordBatch v2 (magic 2): the on-disk and on-wire format of Produce and Fetch records.
    #
    #   bytes = RecordBatch.build([Record.new(key: "k", value: "v")], compression: :gzip)
    #   batch = RecordBatch.decode(bytes)
    #   batch.records.first.value # => "v"
    #
    # Layout (big-endian): BaseOffset int64, Length int32 (bytes after this field), PartitionLeaderEpoch int32,
    # Magic int8, CRC uint32, Attributes int16, LastOffsetDelta int32, BaseTimestamp int64, MaxTimestamp int64,
    # ProducerId int64, ProducerEpoch int16, BaseSequence int32, RecordsCount int32, Records. The CRC-32C covers
    # everything from Attributes to the end. A compressed batch compresses the whole records section as one unit.
    class RecordBatch
      MAGIC = 2
      COMPRESSION_MASK = 0x07
      TIMESTAMP_TYPE_FLAG = 0x08
      TRANSACTIONAL_FLAG = 0x10
      CONTROL_FLAG = 0x20
      DELETE_HORIZON_FLAG = 0x40

      # Bytes of BaseOffset + Length: the minimum needed to know how long the batch is.
      PREFIX_SIZE = 12
      # Offset of Attributes (the first CRC-covered byte).
      CRC_START = 21
      # Header size including RecordsCount.
      HEADER_SIZE = 61
      # Smallest encoded record: length, attributes, timestamp delta, offset delta, key length, value length, header count.
      MIN_RECORD_SIZE = 7

      CONTROL_TYPES = {0 => :abort, 1 => :commit}.freeze
      TIMESTAMP_TYPES = %i[create_time log_append_time].freeze

      attr_reader :base_offset, :partition_leader_epoch, :crc, :attributes, :last_offset_delta,
                  :base_timestamp, :max_timestamp, :producer_id, :producer_epoch, :base_sequence,
                  :records, :bytesize

      def initialize(base_offset:, partition_leader_epoch:, crc:, attributes:, last_offset_delta:, base_timestamp:,
                     max_timestamp:, producer_id:, producer_epoch:, base_sequence:, records:, compression:,
                     bytesize:)
        @base_offset = base_offset
        @partition_leader_epoch = partition_leader_epoch
        @crc = crc
        @attributes = attributes
        @last_offset_delta = last_offset_delta
        @base_timestamp = base_timestamp
        @max_timestamp = max_timestamp
        @producer_id = producer_id
        @producer_epoch = producer_epoch
        @base_sequence = base_sequence
        @records = records
        @compression = compression
        @bytesize = bytesize
      end

      # Codec name (:none, :gzip, ...) or the raw id for an id nobody registered.
      attr_reader :compression

      def last_offset = @base_offset + @last_offset_delta
      def next_offset = last_offset + 1
      def timestamp_type = (@attributes & TIMESTAMP_TYPE_FLAG).zero? ? :create_time : :log_append_time
      def transactional? = (@attributes & TRANSACTIONAL_FLAG) != 0
      def control? = (@attributes & CONTROL_FLAG) != 0
      def delete_horizon? = (@attributes & DELETE_HORIZON_FLAG) != 0

      # Records to hand to the application: none for a control batch.
      def data_records = control? ? [].freeze : @records

      # Transaction markers (commit/abort) when this is a control batch, else an empty Array.
      def control_records
        return [].freeze unless control?
        @records.map do |r|
          key = r.key
          if key.nil? || key.bytesize < 4
            raise Protocol::DecodeError, "control record key must be at least 4 bytes"
          end
          version, type = key.unpack("s>s>")
          ControlRecord.new(offset: r.offset, timestamp: r.timestamp, version: version, type: CONTROL_TYPES.fetch(type, type))
        end
      end

      class << self
        # Encodes `records` (Records or Hashes with :key/:value/:headers/:timestamp/:offset) as one batch.
        #
        # Record offsets default to base_offset + index; timestamps default to the current time. Returns a
        # binary String ready to place in a Produce request.
        #
        # With timestamp_type: :log_append_time the deltas are encoded as given and MaxTimestamp is the latest record
        # timestamp, but decoding reports MaxTimestamp for every record (as Kafka does for broker-stamped batches), so
        # per-record timestamps only survive a round trip for :create_time batches.
        def build(records, base_offset: 0, compression: :none, timestamp_type: :create_time, producer_id: -1,
                  producer_epoch: -1, base_sequence: -1, transactional: false, control: false,
                  partition_leader_epoch: -1, registry: Compression.default)
          raise ArgumentError, "a batch needs at least one record" if records.empty?
          unless TIMESTAMP_TYPES.include?(timestamp_type)
            raise ArgumentError, "timestamp_type must be one of #{TIMESTAMP_TYPES.inspect}"
          end
          codec_id = registry.id_for(compression)

          now = nil
          recs = records.each_with_index.map do |r, i|
            r = Record.new(**r) if r.is_a?(Hash)
            ts = r.timestamp || (now ||= (Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)))
            Record.new(offset: r.offset || base_offset + i, timestamp: ts, key: r.key, value: r.value, headers: r.headers)
          end
          # Offsets must increase monotonically (gaps are fine, as after compaction), as Kafka's builder requires.
          recs.each_with_index do |r, i|
            floor = i.zero? ? base_offset : recs[i - 1].offset + 1
            next if r.offset >= floor
            raise Protocol::EncodeError, "record offsets must increase monotonically (offset #{r.offset} at index #{i}, expected at least #{floor})"
          end
          base_ts = recs.first.timestamp
          max_ts = recs.max_by(&:timestamp).timestamp
          last_offset_delta = recs.map(&:offset).max - base_offset

          body = Protocol::Encoder.new
          recs.each {|r| encode_record(body, r, base_ts, base_offset)}
          payload = body.to_s
          payload = registry.compress(codec_id, payload) unless codec_id.zero?

          attrs = codec_id
          attrs |= TIMESTAMP_TYPE_FLAG if timestamp_type == :log_append_time
          attrs |= TRANSACTIONAL_FLAG if transactional
          attrs |= CONTROL_FLAG if control

          tail = Protocol::Encoder.new
          tail.int16(attrs).int32(last_offset_delta).int64(base_ts).int64(max_ts)
              .int64(producer_id).int16(producer_epoch).int32(base_sequence).int32(recs.size).raw(payload)
          tail = tail.to_s
          crc = CRC32C.checksum(tail)

          out = Protocol::Encoder.new
          out.int64(base_offset).int32(4 + 1 + 4 + tail.bytesize).int32(partition_leader_epoch).int8(MAGIC)
             .uint32(crc).raw(tail)
          out.to_s
        end

        # Decodes exactly one batch from the start of `buffer`; raises if it is truncated.
        def decode(buffer, registry: Compression.default, max_decompressed_size: Compression::DEFAULT_MAX_DECOMPRESSED_SIZE)
          batch = parse(buffer, 0, registry, max_decompressed_size)
          raise Protocol::DecodeError, "truncated record batch (#{buffer.bytesize} bytes)" if batch.nil?
          batch
        end

        # Decodes every complete batch in `buffer` (the RECORDS bytes of a Fetch response).
        #
        # Returns {batches:, partial:}. A trailing incomplete batch, which brokers may send when a fetch
        # size limit cuts it off, is skipped silently and reported through `partial: true`.
        def decode_all(buffer, registry: Compression.default, max_decompressed_size: Compression::DEFAULT_MAX_DECOMPRESSED_SIZE)
          batches = []
          pos = 0
          size = buffer.bytesize
          while pos < size
            batch = parse(buffer, pos, registry, max_decompressed_size)
            return {batches: batches, partial: true} if batch.nil?
            batches << batch
            pos += batch.bytesize
          end
          {batches: batches, partial: false}
        end

        private

        def encode_record(out, r, base_ts, base_offset)
          body = Protocol::Encoder.new
          body.int8(0).varlong(r.timestamp - base_ts).varint(r.offset - base_offset)
          write_bytes(body, r.key)
          write_bytes(body, r.value)
          headers = r.headers || []
          body.varint(headers.size)
          headers.each do |k, v|
            raise Protocol::EncodeError, "header key must not be nil" if k.nil?
            k = k.to_s
            k = k.encode(Encoding::UTF_8) unless k.encoding == Encoding::UTF_8 || k.encoding == Encoding::BINARY
            body.varint(k.bytesize).raw(k)
            write_bytes(body, v)
          end
          body = body.to_s
          out.varint(body.bytesize).raw(body)
        end

        def write_bytes(enc, v)
          if v.nil?
            enc.varint(-1)
          else
            v = v.to_s
            enc.varint(v.bytesize).raw(v)
          end
        end

        # Returns a RecordBatch, or nil when the buffer ends before the batch does.
        def parse(buffer, pos, registry, max_size)
          avail = buffer.bytesize - pos
          return nil if avail < PREFIX_SIZE
          base_offset, length = buffer.unpack("q>l>", offset: pos)
          raise Protocol::DecodeError, "invalid record batch length #{length}" if length < HEADER_SIZE - PREFIX_SIZE
          total = PREFIX_SIZE + length
          return nil if avail < total

          magic = buffer.getbyte(pos + 16)
          raise Protocol::DecodeError, "unsupported record batch magic #{magic} (only #{MAGIC} is supported)" unless magic == MAGIC

          leader_epoch = buffer.unpack1("l>", offset: pos + 12)
          stored_crc = buffer.unpack1("N", offset: pos + 17)
          actual = CRC32C.checksum(buffer.byteslice(pos + CRC_START, total - CRC_START))
          if stored_crc != actual
            raise Protocol::CorruptBatchError,
                  format("record batch at offset %d failed CRC-32C check (stored %08x, computed %08x)", base_offset, stored_crc, actual)
          end

          attrs, last_delta, base_ts, max_ts, producer_id, producer_epoch, base_seq, count =
            buffer.unpack("s>l>q>q>q>s>l>l>", offset: pos + CRC_START)
          codec_id = attrs & COMPRESSION_MASK
          payload = buffer.byteslice(pos + HEADER_SIZE, total - HEADER_SIZE)
          payload = registry.decompress(codec_id, payload, max_size: max_size) unless codec_id.zero?
          raise Protocol::DecodeError, "negative record count #{count}" if count < 0

          # As in Apache Kafka, every record of a LogAppendTime batch carries the batch MaxTimestamp, whatever its delta.
          log_append_time = (attrs & TIMESTAMP_TYPE_FLAG).zero? ? nil : max_ts
          records = decode_records(payload, count, base_offset, base_ts, log_append_time)
          new(base_offset: base_offset, partition_leader_epoch: leader_epoch, crc: stored_crc, attributes: attrs,
              last_offset_delta: last_delta, base_timestamp: base_ts, max_timestamp: max_ts,
              producer_id: producer_id, producer_epoch: producer_epoch, base_sequence: base_seq,
              records: records, compression: registry.name_for(codec_id), bytesize: total)
        end

        def decode_records(payload, count, base_offset, base_ts, log_append_time = nil)
          dec = Protocol::Decoder.new(payload)
          # A record is at least 7 bytes (length, attributes, two deltas, two null lengths, header count), so a
          # larger count can only be corrupt; this keeps the array below the size of the data.
          if count > dec.remaining / MIN_RECORD_SIZE
            raise Protocol::DecodeError, "record count #{count} exceeds payload size"
          end
          records = Array.new(count) do
            len = dec.varint
            raise Protocol::DecodeError, "invalid record length #{len}" if len < 0
            start = dec.pos
            dec.int8 # record attributes, unused
            ts_delta = dec.varlong
            off_delta = dec.varint
            key = read_nullable(dec)
            value = read_nullable(dec)
            n = dec.varint
            raise Protocol::DecodeError, "negative header count #{n}" if n < 0
            # A header is at least 2 bytes (two lengths) and all of them lie inside this record.
            available = [start + len - dec.pos, dec.remaining].min
            raise Protocol::DecodeError, "header count #{n} exceeds record size" if n > available / 2
            headers = Array.new(n) do
              klen = dec.varint
              raise Protocol::DecodeError, "invalid header key length #{klen}" if klen < 0
              hk = dec.take(klen).force_encoding(Encoding::UTF_8)
              [hk, read_nullable(dec)]
            end
            unless dec.pos - start == len
              raise Protocol::DecodeError, "record length mismatch (declared #{len}, parsed #{dec.pos - start})"
            end
            Record.new(offset: base_offset + off_delta, timestamp: log_append_time || base_ts + ts_delta, key: key, value: value, headers: headers.freeze)
          end
          # Kafka rejects a batch whose declared count is smaller than the records it carries.
          raise Protocol::DecodeError, "records still remaining after the declared #{count}" unless dec.eof?
          records.freeze
        end

        def read_nullable(dec)
          len = dec.varint
          return nil if len == -1
          raise Protocol::DecodeError, "invalid length #{len}" if len < 0
          dec.take(len)
        end
      end
    end
  end
end
