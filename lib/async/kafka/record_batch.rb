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

      ZERO_HEADER = ("\0" * HEADER_SIZE).b.freeze
      private_constant :ZERO_HEADER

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

          # Resolve offsets and timestamps without copying the records (Hashes are the only thing converted).
          list = records.to_a
          count = list.size
          offsets = Array.new(count)
          timestamps = Array.new(count)
          now = nil
          base_ts = max_ts = max_offset = nil
          list.each_with_index do |r, i|
            if r.is_a?(Hash)
              list = list.dup if list.equal?(records)
              r = list[i] = Record.new(**r)
            end
            ts = r.timestamp || (now ||= Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond))
            offset = r.offset || base_offset + i
            # Offsets must increase monotonically (gaps are fine, as after compaction), as Kafka's builder requires.
            floor = i.zero? ? base_offset : offsets[i - 1] + 1
            if offset < floor
              raise Protocol::EncodeError, "record offsets must increase monotonically (offset #{offset} at index #{i}, expected at least #{floor})"
            end
            offsets[i] = offset
            timestamps[i] = ts
            base_ts = ts if i.zero?
            max_ts = ts if max_ts.nil? || ts > max_ts
            max_offset = offset if max_offset.nil? || offset > max_offset
          end
          last_offset_delta = max_offset - base_offset

          # One buffer: the 61 header bytes are reserved first and filled in once the records, the length and the
          # CRC are known. A compressed batch encodes its records separately, since they are compressed as one unit.
          compressed = !codec_id.zero?
          buffer = compressed ? String.new(capacity: 1024, encoding: Encoding::BINARY) : ZERO_HEADER.dup
          list.each_with_index {|r, i| encode_record(buffer, r, timestamps[i] - base_ts, offsets[i] - base_offset)}
          if compressed
            payload = registry.compress(codec_id, buffer)
            buffer = ZERO_HEADER.dup
            buffer << payload
          end

          attrs = codec_id
          attrs |= TIMESTAMP_TYPE_FLAG if timestamp_type == :log_append_time
          attrs |= TRANSACTIONAL_FLAG if transactional
          attrs |= CONTROL_FLAG if control

          tail = Protocol::Encoder.new
          tail.int16(attrs).int32(last_offset_delta).int64(base_ts).int64(max_ts)
              .int64(producer_id).int16(producer_epoch).int32(base_sequence).int32(count)
          buffer.bytesplice(CRC_START, HEADER_SIZE - CRC_START, tail.to_s)
          crc = CRC32C.checksum(buffer.byteslice(CRC_START, buffer.bytesize - CRC_START))

          head = Protocol::Encoder.new
          head.int64(base_offset).int32(buffer.bytesize - PREFIX_SIZE).int32(partition_leader_epoch).int8(MAGIC).uint32(crc)
          buffer.bytesplice(0, CRC_START, head.to_s)
          buffer
        end

        # Decodes exactly one batch from the start of `buffer`; raises if it is truncated.
        #
        # `record_factory:` replaces the construction of each Record: it is called with (offset, timestamp, key,
        # value, headers, partition_leader_epoch, timestamp_type) and what it returns becomes an element of
        # `records` (the consumer builds its ConsumerRecords this way instead of converting Records afterwards).
        def decode(buffer, registry: Compression.default, max_decompressed_size: Compression::DEFAULT_MAX_DECOMPRESSED_SIZE,
                   record_factory: nil)
          batch = parse(buffer, 0, registry, max_decompressed_size, record_factory)
          raise Protocol::DecodeError, "truncated record batch (#{buffer.bytesize} bytes)" if batch.nil?
          batch
        end

        # Decodes every complete batch in `buffer` (the RECORDS bytes of a Fetch response).
        #
        # Returns {batches:, partial:}. A trailing incomplete batch, which brokers may send when a fetch
        # size limit cuts it off, is skipped silently and reported through `partial: true`.
        def decode_all(buffer, registry: Compression.default, max_decompressed_size: Compression::DEFAULT_MAX_DECOMPRESSED_SIZE,
                       record_factory: nil)
          batches = []
          pos = 0
          size = buffer.bytesize
          while pos < size
            batch = parse(buffer, pos, registry, max_decompressed_size, record_factory)
            return {batches: batches, partial: true} if batch.nil?
            batches << batch
            pos += batch.bytesize
          end
          {batches: batches, partial: false}
        end

        private

        # Appends one record straight to `out` (a binary String). Its length prefix comes from the field sizes, so
        # nothing is encoded twice; the values are range-checked here with the same errors as Encoder#varint/#varlong.
        def encode_record(out, r, ts_delta, off_delta)
          key = r.key
          key = key.to_s unless key.nil?
          value = r.value
          value = value.to_s unless value.nil?
          headers = r.headers
          if headers.nil? || headers.empty?
            count = 0
            headers = nil
          else
            count = headers.size
            headers = headers.map do |k, v|
              raise Protocol::EncodeError, "header key must not be nil" if k.nil?
              k = k.to_s
              k = k.encode(Encoding::UTF_8) unless k.encoding == Encoding::UTF_8 || k.encoding == Encoding::BINARY
              [k, v.nil? ? nil : v.to_s]
            end
          end
          check!(ts_delta, -0x8000_0000_0000_0000, 0x7fff_ffff_ffff_ffff, "varlong")
          check!(off_delta, -0x8000_0000, 0x7fff_ffff, "varint")
          z_ts = (ts_delta << 1) ^ (ts_delta >> 63)
          z_off = (off_delta << 1) ^ (off_delta >> 31)
          size = 1 + varint_size(z_ts) + varint_size(z_off) + nullable_size(key) + nullable_size(value) + varint_size(count << 1)
          headers&.each {|k, v| size += varint_size(k.bytesize << 1) + k.bytesize + nullable_size(v)}
          check!(size, -0x8000_0000, 0x7fff_ffff, "varint")

          put_varint(out, size << 1)
          out << 0
          put_varint(out, z_ts)
          put_varint(out, z_off)
          put_nullable(out, key)
          put_nullable(out, value)
          put_varint(out, count << 1)
          headers&.each do |k, v|
            put_varint(out, k.bytesize << 1)
            Protocol::Encoder.append_raw(out, k)
            put_nullable(out, v)
          end
        end

        def check!(v, min, max, type)
          return if v.is_a?(Integer) && v >= min && v <= max
          raise Protocol::EncodeError, "#{v.inspect} is not a valid #{type}"
        end

        # Bytes of the unsigned LEB128 form of the zigzag value z.
        def varint_size(z) = z < 0x80 ? 1 : (z.bit_length + 6) / 7

        def nullable_size(v)
          return 1 if v.nil?
          size = v.bytesize
          check!(size, 0, 0x7fff_ffff, "varint")
          varint_size(size << 1) + size
        end

        # `out` is a binary String: Integer#<< appends one byte without allocating.
        def put_varint(out, z)
          while z > 0x7f
            out << ((z & 0x7f) | 0x80)
            z >>= 7
          end
          out << z
        end

        def put_nullable(out, v)
          if v.nil?
            out << 1 # varint -1
          else
            put_varint(out, v.bytesize << 1)
            Protocol::Encoder.append_raw(out, v)
          end
        end

        # Returns a RecordBatch, or nil when the buffer ends before the batch does.
        def parse(buffer, pos, registry, max_size, record_factory = nil)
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
          timestamp_type = (attrs & TIMESTAMP_TYPE_FLAG).zero? ? :create_time : :log_append_time
          records = decode_records(payload, count, base_offset, base_ts, log_append_time, record_factory, leader_epoch, timestamp_type)
          new(base_offset: base_offset, partition_leader_epoch: leader_epoch, crc: stored_crc, attributes: attrs,
              last_offset_delta: last_delta, base_timestamp: base_ts, max_timestamp: max_ts,
              producer_id: producer_id, producer_epoch: producer_epoch, base_sequence: base_seq,
              records: records, compression: registry.name_for(codec_id), bytesize: total)
        end

        def decode_records(payload, count, base_offset, base_ts, log_append_time = nil, record_factory = nil, leader_epoch = -1,
                           timestamp_type = :create_time)
          dec = Protocol::Decoder.new(payload)
          # A record is at least 7 bytes (length, attributes, two deltas, two null lengths, header count), so a
          # larger count can only be corrupt; this keeps the array below the size of the data.
          if count > dec.remaining / MIN_RECORD_SIZE
            raise Protocol::DecodeError, "record count #{count} exceeds payload size"
          end
          records = Array.new(count) do |index|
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
              hv = read_nullable(dec)
              # The last value of the last record ends the buffer, and CRuby shares such a slice with its parent:
              # keeping it would keep the whole fetch response alive. (Slices from the middle are copied.)
              hv = String.new(hv, capacity: hv.bytesize) if hv && index == count - 1 && dec.eof?
              [hk, hv]
            end
            unless dec.pos - start == len
              raise Protocol::DecodeError, "record length mismatch (declared #{len}, parsed #{dec.pos - start})"
            end
            offset = base_offset + off_delta
            timestamp = log_append_time || base_ts + ts_delta
            if record_factory
              record_factory.call(offset, timestamp, key, value, headers.freeze, leader_epoch, timestamp_type)
            else
              Record.new(offset: offset, timestamp: timestamp, key: key, value: value, headers: headers.freeze)
            end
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
