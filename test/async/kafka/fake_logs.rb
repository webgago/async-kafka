# frozen_string_literal: true

require "async/kafka"

# One partition log for FakeBroker's Fetch and ListOffsets: encoded RecordBatches (built with the project's own
# codec) with transaction bookkeeping like a broker's (open transactions, last stable offset, aborted list).
class FakeLog
  Entry = Struct.new(:base_offset, :last_offset, :bytes, :epoch)
  Aborted = Struct.new(:producer_id, :first_offset, :marker_offset)

  attr_reader :entries, :aborted, :start_offset
  attr_accessor :leader_epoch

  def initialize
    @entries = []
    @aborted = []
    @open = {}
    @times = []
    @start_offset = 0
    @next = 0
    @leader_epoch = 0
    @clock = 1_700_000_000_000
  end

  def end_offset = @next

  # KIP-320: [epoch, end offset] of the log of `epoch` as a broker answers OffsetsForLeaderEpoch and Fetch's
  # diverging_epoch check: the largest epoch of the stored batches that is not above `epoch`, and where its log ends
  # (the first offset of the next epoch, or the log end). [-1, -1] when there is none.
  def end_offset_for_epoch(epoch)
    found = @entries.map(&:epoch).uniq.select {|e| e <= epoch}.max
    return [-1, -1] unless found
    after = @entries.find {|e| e.epoch > found}
    [found, after ? after.base_offset : @next]
  end

  # A leader change that loses what followed `offset`: the batches at or after it are dropped (they must start on a
  # batch boundary) and the leader epoch becomes `epoch`.
  def truncate_to(offset, epoch)
    @entries.reject! {|e| e.base_offset >= offset}
    @times.reject! {|record_offset, _| record_offset >= offset}
    @next = offset
    @leader_epoch = epoch
  end
  def high_watermark = @next
  def last_stable_offset = @open.values.min || @next

  # Appends one batch. `records` are Strings (values) or Hashes (key:, value:, headers:, timestamp:).
  # `offsets:` gives explicit record offsets (holes, as after compaction); `last_offset:` makes the batch claim
  # to end later than its last record (records compacted away at the end). Returns the batch's base offset.
  def append(records, compression: :none, producer_id: -1, transactional: false, offsets: nil, last_offset: nil,
    base_offset: nil, registry: Async::Kafka::Compression.default, timestamp_type: :create_time, epoch: nil)
    base = base_offset || offsets&.first || @next
    recs = records.each_with_index.map do |r, i|
      r = {value: r} if r.is_a?(String)
      ts = r[:timestamp] || (@clock += 10)
      Async::Kafka::Record.new(key: r[:key], value: r[:value], headers: r[:headers] || [], timestamp: ts,
        offset: offsets ? offsets[i] : base + i)
    end
    bytes = Async::Kafka::RecordBatch.build(recs, base_offset: base, compression: compression, registry: registry,
      producer_id: producer_id, producer_epoch: producer_id >= 0 ? 0 : -1, transactional: transactional,
      partition_leader_epoch: epoch || @leader_epoch, timestamp_type: timestamp_type)
    last = recs.map(&:offset).max
    if last_offset && last_offset != last
      bytes = bytes.dup
      bytes[23, 4] = [last_offset - base].pack("l>")
      bytes[17, 4] = [Async::Kafka::CRC32C.checksum(bytes.byteslice(21..))].pack("N")
      last = last_offset
    end
    @open[producer_id] ||= base if transactional
    recs.each {|r| @times << [r.offset, r.timestamp]}
    add(base, last, bytes)
    base
  end

  # A transaction marker (:commit or :abort) for `producer_id`.
  def append_control(type, producer_id:)
    code = {abort: 0, commit: 1}.fetch(type)
    marker = Async::Kafka::Record.new(key: [0, code].pack("s>s>"), value: [0, 0].pack("s>l>"), headers: [],
      timestamp: (@clock += 10), offset: @next)
    bytes = Async::Kafka::RecordBatch.build([marker], base_offset: @next, producer_id: producer_id, producer_epoch: 0,
      transactional: true, control: true, partition_leader_epoch: @leader_epoch)
    first = @open.delete(producer_id)
    @aborted << Aborted.new(producer_id, first, @next) if type == :abort && first
    add(@next, @next, bytes)
    @next - 1
  end

  # Raw bytes of one or more batches covering base_offset..last_offset.
  def append_raw(bytes, base_offset:, last_offset:) = add(base_offset, last_offset, bytes)

  # Retention: forget everything below `offset`.
  def delete_before(offset)
    @entries.reject! {|e| e.last_offset < offset}
    @times.reject! {|record_offset, _| record_offset < offset}
    @start_offset = offset
  end

  # [error_code, bytes, aborted transactions] for a fetch at `offset`.
  def read(offset, max_bytes, read_committed:)
    return [1, "".b, []] if offset < @start_offset || offset > @next
    limit = read_committed ? last_stable_offset : @next
    out = "".b
    included_last = offset
    @entries.each do |entry|
      next if entry.last_offset < offset
      break if entry.base_offset >= limit
      break if !out.empty? && out.bytesize + entry.bytes.bytesize > max_bytes
      out << entry.bytes
      included_last = entry.last_offset
    end
    aborted = read_committed ? @aborted.select {|a| a.marker_offset >= offset && a.first_offset <= included_last} : []
    [0, out, aborted]
  end

  # [offset, timestamp] of the first record at or after `timestamp`, or nil.
  def offset_for_time(timestamp) = @times.find {|_, ts| ts >= timestamp}

  private

  def add(base, last, bytes)
    @entries << Entry.new(base, last, bytes, bytes.byteslice(12, 4).unpack1("l>"))
    @next = last + 1 if last + 1 > @next
  end
end
