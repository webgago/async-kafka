# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

CBUF = Async::Kafka::Consumer unless defined?(CBUF)

def cb_record(offset, topic: "t", partition: 0, value: "v")
  CK::ConsumerRecord.new(topic: topic, partition: partition, offset: offset, timestamp: 1, timestamp_type: :create_time,
    key: nil, value: value, headers: [], leader_epoch: 0)
end

def cb_chunk(offsets, next_offset: offsets.last + 1, bytes: nil, **record_options)
  records = offsets.map {|o| cb_record(o, **record_options)}
  CBUF::PartitionBuffer::Chunk.new(records, next_offset, bytes || records.size * 10)
end

def cb_parse(log, offset, **options)
  read = log.read(offset, 10_000_000, read_committed: options[:read_committed] || false)
  CBUF::FetchParser.parse(topic: "t", partition: 0, fetch_offset: offset, data: read[1], aborted: read[2], **options)
end

describe "Async::Kafka::Consumer::PartitionBuffer" do
  it "hands records out in order, counts bytes and records, and reports the new position" do
    changes = []
    buffer = CBUF::PartitionBuffer.new(on_change: ->(bytes, records) {changes << [bytes, records]})
    buffer.push(cb_chunk([0, 1, 2, 3], bytes: 40))
    buffer.push(cb_chunk([4, 5], bytes: 20))
    expect([buffer.bytes, buffer.record_count]).to be == [60, 6]

    records, position = buffer.take(3)
    expect(records.map(&:offset)).to be == [0, 1, 2]
    expect(position).to be == 3
    expect([buffer.bytes, buffer.record_count]).to be == [60, 3] # chunk 1 is not drained yet: its bytes stay charged

    records, position = buffer.take(10)
    expect(records.map(&:offset)).to be == [3, 4, 5]
    expect(position).to be == 6
    expect(buffer).to be(:empty?)
    expect([buffer.bytes, buffer.record_count]).to be == [0, 0]
    expect(changes.sum(&:first)).to be == 0
    expect(changes.sum(&:last)).to be == 0
  end

  it "keeps the latest epoch when consecutive gaps are merged (KIP-320)" do
    buffer = CBUF::PartitionBuffer.new
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 10, 0, nil, 1))
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 20, 0, nil, 2))
    _records, position = buffer.take(10)
    expect(position).to be == 20
    expect(buffer.epoch).to be == 2
  end

  it "moves the position past a chunk's gap, and through empty chunks, without returning records for it" do
    buffer = CBUF::PartitionBuffer.new
    buffer.push(cb_chunk([5, 6], next_offset: 10)) # offsets 7..9 hold only markers / compacted records
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 14, 0))
    records, position = buffer.take(2)
    expect(records.map(&:offset)).to be == [5, 6]
    expect(position).to be == 14
    expect(buffer).to be(:empty?)
  end

  it "coalesces consecutive empty chunks and keeps the latest next_offset" do
    buffer = CBUF::PartitionBuffer.new
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 4, 0))
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 9, 0))
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 12, 0))
    expect(buffer.instance_variable_get(:@chunks).size).to be == 1
    buffer.push(cb_chunk([12, 13]))
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 20, 0))
    expect(buffer.instance_variable_get(:@chunks).size).to be == 3
    records, position = buffer.take(10)
    expect(records.map(&:offset)).to be == [12, 13]
    expect(position).to be == 20
    expect(buffer).to be(:empty?)
  end

  it "stops inside a chunk when the limit is reached" do
    buffer = CBUF::PartitionBuffer.new
    buffer.push(cb_chunk([0, 1, 2], next_offset: 8))
    records, position = buffer.take(2)
    expect(records.size).to be == 2
    expect(position).to be == 2
    records, position = buffer.take(2)
    expect(records.map(&:offset)).to be == [2]
    expect(position).to be == 8
  end

  it "does not keep consumed records of a partly drained chunk referenced" do
    buffer = CBUF::PartitionBuffer.new
    chunk = cb_chunk((0...1000).to_a, bytes: 100_000)
    buffer.push(chunk)
    records, position = buffer.take(999)
    expect(records.size).to be == 999
    expect(position).to be == 999
    expect([buffer.record_count, buffer.bytes]).to be == [1, 100_000]
    # only the one record still to be delivered may be referenced by the buffer's chunk
    expect(chunk.records.count {|r| !r.nil?}).to be == 1
    records, position = buffer.take(5)
    expect(records.map(&:offset)).to be == [999]
    expect(position).to be == 1000
    expect(buffer).to be(:empty?)
  end

  it "keeps a chunk's full byte charge until its last record is taken" do
    changes = [0, 0]
    buffer = CBUF::PartitionBuffer.new(on_change: ->(b, r) {changes[0] += b; changes[1] += r})
    # nine small records, then one that makes up most of the chunk's bytes
    buffer.push(cb_chunk((0..9).to_a, bytes: 10_000))
    records, position = buffer.take(9)
    expect(records.size).to be == 9
    expect(position).to be == 9
    # the large record is still undelivered: its share (and the rest of the charge) must stay counted
    expect([buffer.bytes, buffer.record_count]).to be == [10_000, 1]
    expect(changes).to be == [10_000, 1]
    records, position = buffer.take(1)
    expect(records.map(&:offset)).to be == [9]
    expect(position).to be == 10
    expect([buffer.bytes, buffer.record_count]).to be == [0, 0]
    expect(changes).to be == [0, 0]
    expect(buffer).to be(:empty?)
  end

  it "releases each chunk's bytes only when that chunk is drained, with several chunks and gaps" do
    buffer = CBUF::PartitionBuffer.new
    buffer.push(cb_chunk([0, 1], next_offset: 5, bytes: 100))
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 8, 0))
    buffer.push(cb_chunk([8, 9], bytes: 300))
    buffer.take(1)
    expect([buffer.bytes, buffer.record_count]).to be == [400, 3]
    buffer.take(2) # finishes the first chunk and takes one record of the third
    expect([buffer.bytes, buffer.record_count]).to be == [300, 1]
    buffer.take(1)
    expect([buffer.bytes, buffer.record_count]).to be == [0, 0]
    expect(buffer).to be(:empty?)
  end

  it "returns no position when it is empty, and clear releases the accounting" do
    changes = [0, 0]
    buffer = CBUF::PartitionBuffer.new(on_change: ->(b, r) {changes[0] += b; changes[1] += r})
    expect(buffer.take(5)).to be == [[], nil]
    buffer.push(cb_chunk([0, 1, 2], bytes: 33))
    buffer.take(1)
    buffer.clear
    expect(changes).to be == [0, 0]
    expect(buffer).to be(:empty?)
  end
end

describe "Async::Kafka::Consumer::Positions" do
  def positions(reset: :earliest) = CBUF::Positions.new(fetch_size: 1000, default_reset: reset)

  it "keeps the state of partitions that stay assigned and reports what was added and removed" do
    pos = positions
    added, removed = pos.assign([TP["a", 0], TP["a", 1]])
    expect(added.map(&:tp)).to be == [TP["a", 0], TP["a", 1]]
    expect(removed).to be == []
    kept = pos[TP["a", 1]]
    kept.seek(7)
    added, removed = pos.assign([TP["a", 1], TP["b", 0]], {TP["b", 0] => 3})
    expect(added.map(&:tp)).to be == [TP["b", 0]]
    expect(removed.map(&:tp)).to be == [TP["a", 0]]
    expect(pos[TP["a", 1]]).to be_equal(kept)
    expect(kept.position).to be == 7
    expect(pos[TP["b", 0]].position).to be == 3
    expect(pos.assignment).to be == [TP["a", 1], TP["b", 0]]
    expect(removed.first.revoked).to be == true
  end

  it "starts unpositioned partitions with the reset strategy, or with a NoOffsetError for :none" do
    pos = positions(reset: :latest)
    pos.assign([TP["a", 0]])
    state = pos[TP["a", 0]]
    expect(state.position).to be == nil
    expect(state.reset_strategy).to be == :latest

    none = positions(reset: :none)
    none.assign([TP["a", 0]])
    error = none.pop_error
    expect(error).to be_a(CK::NoOffsetError)
    expect(error.message).to be(:include?, "a-0")
    expect(none[TP["a", 0]].halted).to be == true
  end

  it "takes records round-robin so the starting partition rotates" do
    pos = positions
    pos.assign([TP["a", 0], TP["a", 1], TP["a", 2]], {TP["a", 0] => 0, TP["a", 1] => 0, TP["a", 2] => 0})
    3.times {|i| pos[TP["a", i]].buffer.push(cb_chunk((0...30).to_a, partition: i))}
    order = 6.times.map do
      records, = pos.take(10)
      expect(records.size).to be == 10
      records.map(&:partition).uniq
    end
    expect(order).to be == [[0], [1], [2], [0], [1], [2]]
  end

  it "fills one poll from several partitions and keeps each partition in order" do
    pos = positions
    pos.assign([TP["a", 0], TP["a", 1]], {TP["a", 0] => 0, TP["a", 1] => 0})
    pos[TP["a", 0]].buffer.push(cb_chunk([0, 1], partition: 0))
    pos[TP["a", 1]].buffer.push(cb_chunk([0, 1, 2], partition: 1))
    records, touched = pos.take(4)
    expect(records.map {|r| [r.partition, r.offset]}).to be == [[0, 0], [0, 1], [1, 0], [1, 1]]
    expect(touched.size).to be == 2
    expect(pos[TP["a", 0]].position).to be == 2
    expect(pos[TP["a", 1]].position).to be == 2
  end

  it "tracks the buffered totals and drops them with a revoked partition" do
    pos = positions
    pos.assign([TP["a", 0], TP["a", 1]], {TP["a", 0] => 0, TP["a", 1] => 0})
    pos[TP["a", 0]].buffer.push(cb_chunk([0, 1], bytes: 20))
    pos[TP["a", 1]].buffer.push(cb_chunk([0], bytes: 10, partition: 1))
    expect([pos.buffered_bytes, pos.buffered_records]).to be == [30, 3]
    expect(pos).to be(:over_limits?, 30, 100)
    expect(pos).to be(:over_limits?, 100, 3)
    expect(pos.over_limits?(31, 4)).to be == false
    pos.revoke([TP["a", 0]])
    expect([pos.buffered_bytes, pos.buffered_records]).to be == [10, 1]
    expect(pos.snapshot).to be == {TP["a", 1] => 0}
  end

  it "invalidates tokens on seek, discard and revoke so late answers are recognised" do
    pos = positions
    pos.assign([TP["a", 0]], {TP["a", 0] => 5})
    state = pos[TP["a", 0]]
    token = state.token
    expect(state.current?(token)).to be == true
    state.buffer.push(cb_chunk([5, 6]))
    state.fetch_offset = 7
    state.discard_buffer
    expect(state.fetch_offset).to be == 5
    expect(state.current?(token)).to be == false
    token = state.token
    pos.revoke([TP["a", 0]])
    expect(state.current?(token)).to be == false
  end
end

describe "Async::Kafka::Consumer::FetchParser" do
  it "returns data records with absolute offsets, timestamps and the batch's leader epoch" do
    log = FakeLog.new
    log.leader_epoch = 4
    log.append([{key: "k", value: "v", headers: [["h", "1"]], timestamp: 1234}, "second"], base_offset: 10)
    parsed = cb_parse(log, 10)
    expect(parsed.records.map(&:offset)).to be == [10, 11]
    first = parsed.records.first
    expect(first.key).to be == "k"
    expect(first.value).to be == "v"
    expect(first.headers).to be == [["h", "1"]]
    expect(first.timestamp).to be == 1234
    expect(first.timestamp_type).to be == :create_time
    expect(first.leader_epoch).to be == 4
    expect(parsed.next_offset).to be == 12
    expect(parsed.bytes).to be > 0
  end

  it "skips the records of a batch that lie below the fetch offset" do
    log = FakeLog.new
    log.append(%w[a b c d])
    parsed = cb_parse(log, 2)
    expect(parsed.records.map(&:value)).to be == %w[c d]
    expect(parsed.next_offset).to be == 4
  end

  it "advances past control batches without returning them, even when nothing else is there" do
    log = FakeLog.new
    log.append(%w[a], producer_id: 7, transactional: true)
    log.append_control(:commit, producer_id: 7)
    parsed = cb_parse(log, 1)
    expect(parsed.records).to be == []
    expect(parsed.next_offset).to be == 2
    expect(parsed.batches).to be == 1
  end

  it "advances past compacted holes and batches that end after their last record" do
    log = FakeLog.new
    log.append(%w[a c], offsets: [0, 2], last_offset: 4) # offsets 1, 3, 4 were compacted away
    log.append(%w[x], base_offset: 9)
    parsed = cb_parse(log, 0)
    expect(parsed.records.map(&:offset)).to be == [0, 2, 9]
    expect(parsed.next_offset).to be == 10
    parsed = cb_parse(log, 3) # the first batch still covers offset 3
    expect(parsed.records.map(&:offset)).to be == [9]
    expect(parsed.next_offset).to be == 10
  end

  it "advances to the end of a batch whose remaining offsets hold no records" do
    log = FakeLog.new
    log.append(%w[a], last_offset: 6) # the batch claims offsets 0..6, only offset 0 survived
    parsed = cb_parse(log, 3)
    expect(parsed.records).to be == []
    expect(parsed.next_offset).to be == 7
    expect(parsed.batches).to be == 1
  end

  it "drops a trailing partial batch and reports it" do
    log = FakeLog.new
    log.append(%w[a b])
    log.append(%w[c d])
    data = log.read(0, 10_000_000, read_committed: false)[1]
    cut = data.byteslice(0, data.bytesize - 5)
    parsed = CBUF::FetchParser.parse(topic: "t", partition: 0, fetch_offset: 0, data: cut)
    expect(parsed.records.map(&:value)).to be == %w[a b]
    expect(parsed.next_offset).to be == 2
    expect(parsed.partial).to be == true
    expect(parsed.needed_bytes).to be == log.entries.last.bytes.bytesize
    expect(parsed.error).to be == nil
  end

  it "reports a first batch that is cut: no batches, partial, and how much it needs" do
    log = FakeLog.new
    log.append(%w[a b c])
    bytes = log.entries.first.bytes
    parsed = CBUF::FetchParser.parse(topic: "t", partition: 0, fetch_offset: 0, data: bytes.byteslice(0, 30))
    expect(parsed.batches).to be == 0
    expect(parsed.partial).to be == true
    expect(parsed.needed_bytes).to be == bytes.bytesize
    parsed = CBUF::FetchParser.parse(topic: "t", partition: 0, fetch_offset: 0, data: bytes.byteslice(0, 5))
    expect([parsed.batches, parsed.partial, parsed.needed_bytes]).to be == [0, true, nil]
  end

  it "returns the batches before an undecodable one and the error for it" do
    log = FakeLog.new
    registry = CK::Compression::Registry.new.register(:snappy, id: 2, codec: CK::Compression::None)
    log.append(%w[a b])
    log.append(%w[c], compression: :snappy, registry: registry)
    parsed = cb_parse(log, 0)
    expect(parsed.records.map(&:value)).to be == %w[a b]
    expect(parsed.next_offset).to be == 2
    expect(parsed.error).to be_a(CK::RecordDecodeError)
    expect(parsed.error.message).to be(:include?, "snappy")
    expect(parsed.error.offset).to be == 2
    expect(parsed.error.topic).to be == "t"
  end

  it "reports a corrupt batch (CRC mismatch)" do
    log = FakeLog.new
    log.append(%w[a b])
    bytes = log.entries.first.bytes.dup
    bytes.setbyte(bytes.bytesize - 1, bytes.getbyte(bytes.bytesize - 1) ^ 0xff)
    parsed = CBUF::FetchParser.parse(topic: "t", partition: 0, fetch_offset: 0, data: bytes)
    expect(parsed.records).to be == []
    expect(parsed.error).to be_a(CK::RecordDecodeError)
    expect(parsed.error.cause).to be_a(CK::Protocol::CorruptBatchError)
  end

  it "decodes gzip batches" do
    log = FakeLog.new
    log.append(%w[a b c], compression: :gzip)
    expect(cb_parse(log, 0).records.map(&:value)).to be == %w[a b c]
  end

  describe "read_committed" do
    def txn_log
      log = FakeLog.new
      log.append(%w[p1-a], producer_id: 1, transactional: true) # 0
      log.append(%w[p2-a], producer_id: 2, transactional: true) # 1
      log.append(%w[plain], producer_id: -1) # 2
      log.append(%w[p1-b], producer_id: 1, transactional: true) # 3
      log.append_control(:abort, producer_id: 1) # 4
      log.append(%w[p2-b], producer_id: 2, transactional: true) # 5
      log.append_control(:commit, producer_id: 2) # 6
      log.append(%w[after], producer_id: 1, transactional: true) # 7
      log.append_control(:commit, producer_id: 1) # 8
      log
    end

    it "skips the data of aborted transactions only, with interleaved producers" do
      parsed = cb_parse(txn_log, 0, read_committed: true)
      expect(parsed.records.map(&:value)).to be == %w[p2-a plain p2-b after]
      expect(parsed.next_offset).to be == 9
    end

    it "returns aborted data under read_uncommitted, still without control records" do
      parsed = cb_parse(txn_log, 0, read_committed: false)
      expect(parsed.records.map(&:value)).to be == %w[p1-a p2-a plain p1-b p2-b after]
      expect(parsed.next_offset).to be == 9
    end

    it "knows an aborted transaction that began before the fetch offset" do
      parsed = cb_parse(txn_log, 3, read_committed: true)
      expect(parsed.records.map(&:value)).to be == %w[p2-b after]
    end

    it "does not skip a producer's later committed transaction after an abort marker" do
      log = FakeLog.new
      log.append(%w[x], producer_id: 1, transactional: true)
      log.append_control(:abort, producer_id: 1)
      log.append(%w[y], producer_id: 1, transactional: true)
      log.append_control(:commit, producer_id: 1)
      parsed = cb_parse(log, 0, read_committed: true)
      expect(parsed.records.map(&:value)).to be == %w[y]
    end

    it "treats non-transactional idempotent batches as ordinary data" do
      log = FakeLog.new
      log.append(%w[x], producer_id: 5, transactional: false)
      parsed = cb_parse(log, 0, read_committed: true)
      expect(parsed.records.map(&:value)).to be == %w[x]
    end
  end

  describe "FakeLog retention" do
    it "offset_for_time never returns an offset below start_offset after delete_before" do
      log = FakeLog.new
      log.append(%w[a b c d e])
      log.delete_before(3)
      offset, = log.offset_for_time(0)
      expect(offset).to be == log.start_offset
    end
  end
end

describe "Async::Kafka::Consumer buffered-partition tracking" do
  def flips_of
    flips = []
    [CBUF::PartitionBuffer.new(on_empty_change: ->(buffered) {flips << buffered}), flips]
  end

  it "reports the transitions between empty and holding data, a gap included, once each" do
    buffer, flips = flips_of
    buffer.push(cb_chunk([0, 1, 2]))
    buffer.push(cb_chunk([3, 4]))
    expect(flips).to be == [true]
    buffer.take(4)
    expect(flips).to be == [true]
    buffer.take(10)
    expect(flips).to be == [true, false]
    buffer.take(10) # already empty: nothing to report
    buffer.clear
    expect(flips).to be == [true, false]
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 7, 0)) # a gap is not empty: take must still move the position
    expect(flips).to be == [true, false, true]
    buffer.push(CBUF::PartitionBuffer::Chunk.new([], 9, 0))
    expect(buffer.take(1)).to be == [[], 9]
    expect(flips).to be == [true, false, true, false]
    buffer.push(cb_chunk([9]))
    buffer.clear
    expect(flips.last(2)).to be == [true, false]
  end

  it "keeps Positions#buffered_states equal to the partitions that have data, through take, clear, pause and revoke" do
    positions = CBUF::Positions.new(fetch_size: 1000, default_reset: :earliest)
    tps = [TP["t", 0], TP["t", 1], TP["t", 2]]
    positions.assign(tps)
    expect(positions.buffered_states).to be == []
    expect(positions.buffered_besides?(tps[0])).to be == false
    positions[tps[0]].buffer.push(cb_chunk([0, 1]))
    expect(positions.buffered_besides?(tps[0])).to be == false # only itself
    expect(positions.buffered_besides?(tps[1])).to be == true
    positions[tps[2]].buffer.push(cb_chunk([0], partition: 2))
    expect(positions.buffered_states.map(&:tp)).to be == [tps[0], tps[2]]
    expect(positions.buffered_besides?(tps[0])).to be == true
    records, = positions.take(10)
    expect(records.size).to be == 3
    expect(positions.buffered_states).to be == []
    positions[tps[1]].buffer.push(cb_chunk([5], partition: 1))
    positions[tps[1]].discard_buffer
    expect(positions.buffered_states).to be == []
    positions[tps[2]].buffer.push(cb_chunk([0], partition: 2))
    positions[tps[0]].buffer.push(cb_chunk([0]))
    positions.revoke([tps[2]])
    expect(positions.buffered_states.map(&:tp)).to be == [tps[0]]
    positions.assign([tps[0]]) # tps[1] is dropped as well
    expect(positions.buffered_states.map(&:tp)).to be == [tps[0]]
    expect(positions.buffered_besides?(tps[0])).to be == false
  end

  it "gives the Consumer the same answers through buffered_partitions and buffered_besides?" do
    ct_run(topics: {"t" => 3}) do |consumer, broker|
      3.times {|p| ct_log(broker, "t", p).append(%w[a b])}
      tps = [TP["t", 0], TP["t", 1], TP["t", 2]]
      consumer.assign(tps)
      expect(ct_until {consumer.buffered_partitions.size == 3}).to be == true
      expect(consumer.buffered_besides?(tps[0])).to be == true
      expect(ct_collect(consumer, 6).size).to be == 6
      expect(consumer.buffered_partitions).to be == []
      expect(consumer.buffered_besides?(tps[0])).to be == false
    end
  end
end
