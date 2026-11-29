# frozen_string_literal: true

require "async/kafka"

describe "RecordBatch record_factory and FetchParser" do
  K = Async::Kafka
  TS0 = 1_700_000_000_000

  def records
    [K::Record.new(timestamp: TS0, key: "a", value: "1", headers: [["h", "x"], ["n", nil]]),
      K::Record.new(timestamp: TS0 + 9, key: nil, value: nil),
      K::Record.new(timestamp: TS0 + 20, key: "c", value: "3".b)]
  end

  it "hands the factory every field of each record plus the batch's leader epoch and timestamp type" do
    bytes = K::RecordBatch.build(records, base_offset: 10, partition_leader_epoch: 4)
    calls = []
    batch = K::RecordBatch.decode(bytes, record_factory: ->(*args) {calls << args; args.first})
    expect(batch.records).to be == [10, 11, 12]
    expect(calls).to be == [
      [10, TS0, "a", "1", [["h", "x"], ["n", nil]], 4, :create_time],
      [11, TS0 + 9, nil, nil, [], 4, :create_time],
      [12, TS0 + 20, "c", "3", [], 4, :create_time]
    ]
    expect(calls.all? {|c| c[4].frozen?}).to be == true
  end

  it "reports :log_append_time and the batch max timestamp to the factory" do
    bytes = K::RecordBatch.build(records, timestamp_type: :log_append_time)
    seen = []
    K::RecordBatch.decode(bytes, record_factory: ->(offset, ts, _k, _v, _h, _e, type) {seen << [ts, type]})
    expect(seen).to be == [[TS0 + 20, :log_append_time]] * 3
  end

  it "keeps building plain Records without a factory" do
    batch = K::RecordBatch.decode(K::RecordBatch.build(records, base_offset: 5))
    expect(batch.records.map(&:class).uniq).to be == [K::Record]
    expect(batch.records.map(&:offset)).to be == [5, 6, 7]
  end

  it "makes FetchParser build ConsumerRecords with the same fields as converting the Records" do
    data = K::RecordBatch.build(records, base_offset: 100, partition_leader_epoch: 7) +
      K::RecordBatch.build(records, base_offset: 103, partition_leader_epoch: 8, timestamp_type: :log_append_time)
    parsed = K::Consumer::FetchParser.parse(topic: "orders", partition: 3, fetch_offset: 101, data: data)
    expected = K::RecordBatch.decode_all(data)[:batches].flat_map do |b|
      b.records.map do |r|
        K::ConsumerRecord.new(topic: "orders", partition: 3, offset: r.offset, timestamp: r.timestamp,
          timestamp_type: b.timestamp_type, key: r.key, value: r.value, headers: r.headers, leader_epoch: b.partition_leader_epoch)
      end
    end.select {|r| r.offset >= 101}
    expect(parsed.records).to be == expected
    expect(parsed.records.size).to be == 5
    expect(parsed.records.map(&:raw_key)).to be == parsed.records.map(&:key)
    expect(parsed.records.map(&:raw_value)).to be == parsed.records.map(&:value)
    expect(parsed.next_offset).to be == 106
    expect(parsed.bytes).to be == parsed.records.sum {|r| 128 + (r.key&.bytesize || 0) + (r.value&.bytesize || 0) + r.headers.sum {|k, v| k.bytesize + (v&.bytesize || 0)}}
  end

  it "does not let the last header value of a batch keep the whole response alive (CRuby shares tail slices)" do
    skip "CRuby only" unless RUBY_ENGINE == "ruby"
    require "objspace"
    recs = Array.new(300) {|i| K::Record.new(timestamp: TS0 + i, key: "k#{i}", value: "v" * 100, headers: [["h", "tail-value-#{i}" * 4]])}
    data = K::RecordBatch.build(recs)
    parsed = K::Consumer::FetchParser.parse(topic: "t", partition: 0, fetch_offset: 0, data: data)
    last = parsed.records.last.headers.last.last
    expect(last).to be == "tail-value-299" * 4
    expect(ObjectSpace.dump(last)).not.to be(:include?, '"shared":true')
    # and decoding stays equal to what was encoded
    expect(parsed.records.map {|r| r.headers.first.last}).to be == recs.map {|r| r.headers.first.last}
  end
end
