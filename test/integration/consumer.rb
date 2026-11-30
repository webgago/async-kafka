# frozen_string_literal: true

# Consumer integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see broker.rb).
#
# Checks that compare with the broker's own tools (console consumer/producer, kafka-get-offsets.sh,
# kafka-dump-log.sh, the producer perf test) run inside the broker's Docker container and only run when
# KAFKA_CONTAINER names it. KAFKA_RESTART_TEST=1 additionally enables the test that restarts the container
# while consuming. The transaction and compaction tests wait for the broker (bounded) and are skipped without
# the container.
require "open3"
require "async/kafka"

require_relative "support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

if ENV["KAFKA_BOOTSTRAP"]

  IC_CONTAINER = ENV["KAFKA_CONTAINER"]
  IC_CLI = "/opt/kafka/bin"

  def ic_cli(tool, *args, stdin: nil, allow_failure: false)
    out, err, status = Open3.capture3("docker", "exec", "-i", IC_CONTAINER, "#{IC_CLI}/#{tool}", *args,
      stdin_data: stdin || "")
    raise "#{tool} failed (#{status.exitstatus}): #{err}" unless status.success? || allow_failure
    out
  end

  # Waits (bounded) until the broker answers metadata requests, e.g. after a restart.
  def ic_wait_ready(seconds = 60)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
    begin
      Sync do
        cluster = it_cluster
        begin
          cluster.refresh_metadata!
        ensure
          cluster.close
        end
      end
    rescue IT::Error
      raise if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 1
      retry
    end
  end

  def ic_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  # Creates a topic with our own CreateTopics (so it works without the container).
  def ic_topic(prefix, partitions, configs = {})
    ic_wait_ready
    name = ic_unique(prefix)
    Sync do
      cluster = it_cluster
      cluster.refresh_metadata!
      topic_configs = configs.map {|k, v| IT_MESSAGES::CreateTopicsRequest::CreatableTopicConfig.new(name: k.to_s, value: v.to_s)}
      topic = IT_MESSAGES::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
        replication_factor: 1, configs: topic_configs)
      request = IT_MESSAGES::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000)
      cluster.request(cluster.brokers.first.node_id, request).topics.each do |result|
        IT::Errors.raise_for(result.error_code, "CreateTopics #{result.name}")
      end
      cluster.close
    end
    name
  end

  def ic_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def ic_consumer(**options)
    IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, auto_offset_reset: :earliest, **options)
  end

  def ic_tps(topic, partitions) = Array.new(partitions) {|i| TP[topic, i]}

  # Polls until `count` records arrived (or `seconds` passed).
  def ic_drain(consumer, count, seconds: 30, max_records: 1000)
    deadline = ic_clock + seconds
    records = []
    while records.size < count && ic_clock < deadline
      records.concat(consumer.poll(timeout: 1.0, max_records: max_records))
    end
    records
  end

  def ic_produce(topic, count, partitions: nil, **options)
    Sync do
      producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005, **options)
      handles = Array.new(count) {|i| producer.produce(topic, yield(i), **partitions_for(partitions, i))}
      producer.flush
      reports = handles.map {|h| h.wait(timeout: 30)}
      producer.close
      reports
    end
  end

  def partitions_for(partitions, i) = partitions ? {partition: partitions.call(i)} : {}

  # What the broker's console consumer prints for a topic: [{partition:, offset:, headers:, key:, value:}].
  def ic_console(topic, count, isolation: "read_uncommitted", idle_ms: 30_000)
    out = ic_cli("kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic,
      "--from-beginning", "--property", "print.key=true", "--property", "print.headers=true",
      "--property", "print.partition=true", "--property", "print.offset=true", "--isolation-level", isolation,
      "--timeout-ms", idle_ms.to_s, "--max-messages", count.to_s)
    out.lines(chomp: true).filter_map do |line|
      next unless line.start_with?("Partition:")
      partition, offset, headers, key, value = line.split("\t", 5)
      {partition: partition.delete_prefix("Partition:").to_i, offset: offset.delete_prefix("Offset:").to_i,
       headers: headers, key: key, value: value}
    end
  end

  # The same shape for our records, in the console consumer's text format.
  def ic_row(record)
    headers = record.headers.empty? ? "NO_HEADERS" : record.headers.map {|k, v| "#{k}:#{v.nil? ? "null" : v}"}.join(",")
    {partition: record.partition, offset: record.offset, headers: headers, key: record.key.nil? ? "null" : record.key,
     value: record.value.nil? ? "null" : record.value}
  end

  def ic_sorted(rows) = rows.sort_by {|r| [r[:partition], r[:offset]]}

  def ic_offsets(topic, time)
    ic_cli("kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic, "--time", time.to_s)
      .lines(chomp: true).to_h {|l| t, p, o = l.split(":"); [TP[t, p.to_i], o.to_i]}
  end

  describe "Consumer against a real broker (#{IT_BOOTSTRAP})" do
    it "consumes what the Producer wrote in order, with keys, values, headers, timestamps and offsets" do
      topic = ic_topic("m6a-basic", 3)
      reports = ic_produce(topic, 60, partitions: ->(i) {i % 3}) {|i| "value-#{i}"}
      Sync do
        consumer = ic_consumer
        consumer.assign(ic_tps(topic, 3))
        records = ic_drain(consumer, 60)
        consumer.close
        expect(records.size).to be == 60
        3.times do |p|
          mine = records.select {|r| r.partition == p}
          expect(mine.map(&:offset)).to be == (0...20).to_a
          expect(mine.map(&:value)).to be == (0...60).select {|i| i % 3 == p}.map {|i| "value-#{i}"}
        end
        expect(records.map(&:topic).uniq).to be == [topic]
        expect(records.all? {|r| r.timestamp > 1_600_000_000_000 && r.timestamp_type == :create_time}).to be == true
        expect(records.map {|r| [r.partition, r.offset]}.sort).to be == reports.map {|r| [r.partition, r.offset]}.sort
      end
    end

    it "returns the same keys, values, headers, offsets and partitions as the console consumer" do
      skip_unless_container = IC_CONTAINER
      next unless skip_unless_container
      topic = ic_topic("m6a-compare", 3)
      sent = 0
      Sync do
        plain = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
        zipped = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005, compression: :gzip)
        3.times do |round|
          [[plain, "plain"], [zipped, "gzip"]].each do |producer, kind|
            50.times do |i|
              n = sent
              headers = n % 5 == 0 ? {} : {"kind" => kind, "n" => n.to_s, "trace" => "t-#{n % 3}"}
              producer.produce(topic, "#{kind}-#{round}-#{i}", key: n % 7 == 0 ? nil : "key-#{n % 11}", headers: headers)
              sent += 1
            end
            producer.flush # several batches per partition and codec
          end
        end
        plain.close
        zipped.close
      end
      # plus records written by the broker's own console producer
      input = Array.new(40) {|i| "ck#{i % 5}:console-#{i}"}.join("\n") + "\n"
      ic_cli("kafka-console-producer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic, "--property",
        "parse.key=true", "--property", "key.separator=:", stdin: input)
      total = sent + 40
      theirs = ic_console(topic, total)
      expect(theirs.size).to be == total
      Sync do
        consumer = ic_consumer
        consumer.assign(ic_tps(topic, 3))
        records = ic_drain(consumer, total)
        consumer.close
        expect(records.size).to be == total
        expect(ic_sorted(records.map {|r| ic_row(r)})).to be == ic_sorted(theirs)
        3.times do |p|
          offsets = records.select {|r| r.partition == p}.map(&:offset)
          expect(offsets).to be == offsets.sort # per-partition order
          expect(offsets).to be == (0...offsets.size).to_a
        end
        expect(records.any? {|r| r.headers.any? {|k, _| k == "trace"}}).to be == true
        expect(records.any? {|r| r.key.nil?}).to be == true
      end
    end

    it "honours auto_offset_reset earliest and latest, and a consumer at the end sees what is produced afterwards" do
      topic = ic_topic("m6a-reset", 1)
      ic_produce(topic, 10) {|i| "old-#{i}"}
      Sync do
        earliest = ic_consumer(auto_offset_reset: :earliest)
        earliest.assign([TP[topic, 0]])
        expect(ic_drain(earliest, 10).map(&:value)).to be == (0...10).map {|i| "old-#{i}"}
        earliest.close

        latest = ic_consumer(auto_offset_reset: :latest)
        latest.assign([TP[topic, 0]])
        expect(latest.position(TP[topic, 0])).to be == 10
        expect(latest.poll(timeout: 0.5)).to be == []
        ic_produce(topic, 5) {|i| "new-#{i}"}
        records = ic_drain(latest, 5)
        expect(records.map(&:value)).to be == (0...5).map {|i| "new-#{i}"}
        expect(records.first.offset).to be == 10
        latest.close

        none = ic_consumer(auto_offset_reset: :none)
        none.assign([TP[topic, 0]])
        expect {none.poll(timeout: 1)}.to raise_exception(IT::NoOffsetError)
        none.seek(TP[topic, 0], 8)
        expect(ic_drain(none, 7).map(&:offset)).to be == (8...15).to_a
        none.close
      end
    end

    it "handles an offset that is out of range per auto_offset_reset" do
      topic = ic_topic("m6a-range", 1)
      ic_produce(topic, 5) {|i| "v#{i}"}
      Sync do
        high = ic_consumer(auto_offset_reset: :earliest)
        high.assign([TP[topic, 0]], offsets: {TP[topic, 0] => 999})
        expect(ic_drain(high, 5).map(&:offset)).to be == (0...5).to_a
        high.close
        none = ic_consumer(auto_offset_reset: :none)
        none.assign([TP[topic, 0]], offsets: {TP[topic, 0] => 999})
        error = begin
          none.poll(timeout: 5)
        rescue IT::Error => e
          e
        end
        expect(error).to be_a(IT::OffsetOutOfRangeError)
        expect(error.offset).to be == 999
        none.close
      end
    end

    it "supports seek, seek_to_end, seek_to_beginning, pause and resume" do
      topic = ic_topic("m6a-seek", 2)
      ic_produce(topic, 40, partitions: ->(i) {i % 2}) {|i| "v#{i}"}
      Sync do
        consumer = ic_consumer
        consumer.assign(ic_tps(topic, 2))
        first = ic_drain(consumer, 40)
        expect(first.size).to be == 40

        consumer.seek(TP[topic, 0], 15)
        consumer.seek(TP[topic, 1], 18)
        again = ic_drain(consumer, 5 + 2)
        expect(again.select {|r| r.partition == 0}.map(&:offset)).to be == (15...20).to_a
        expect(again.select {|r| r.partition == 1}.map(&:offset)).to be == [18, 19]

        consumer.seek_to_end(*ic_tps(topic, 2))
        expect(consumer.poll(timeout: 0.5)).to be == []
        expect(consumer.positions).to be == {TP[topic, 0] => 20, TP[topic, 1] => 20}
        consumer.seek_to_beginning(*ic_tps(topic, 2))
        expect(ic_drain(consumer, 40).size).to be == 40

        consumer.seek_to_beginning(*ic_tps(topic, 2))
        consumer.pause(TP[topic, 0])
        only = ic_drain(consumer, 20, seconds: 10)
        expect(only.map(&:partition).uniq).to be == [1]
        expect(consumer.poll(timeout: 0.5).map(&:partition).uniq - [1]).to be == []
        consumer.resume(TP[topic, 0])
        rest = ic_drain(consumer, 20)
        expect(rest.map(&:partition).uniq).to be == [0]
        expect(rest.map(&:offset)).to be == (0...20).to_a
        consumer.close
      end
    end

    it "beginning_offsets, end_offsets and offsets_for_times match kafka-get-offsets.sh" do
      next unless IC_CONTAINER
      # the records carry 2023 timestamps: keep the broker's retention check (time based) from deleting them
      topic = ic_topic("m6a-offsets", 3, "retention.ms" => -1)
      Sync do
        producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
        stamps = {}
        30.times do |i|
          ts = 1_700_000_000_000 + i * 1000
          stamps[i] = ts
          producer.produce(topic, "v#{i}", partition: i % 3, timestamp: ts)
        end
        producer.flush
        producer.close
        consumer = ic_consumer
        tps = ic_tps(topic, 3)
        ends = consumer.end_offsets(tps)
        begins = consumer.beginning_offsets(tps)
        expect(ends).to be == ic_offsets(topic, -1)
        expect(begins).to be == ic_offsets(topic, -2)
        expect(ends.values).to be == [10, 10, 10]
        wanted = 1_700_000_000_000 + 12_500
        found = consumer.offsets_for_times(tps.to_h {|tp| [tp, wanted]})
        expect(found.transform_values(&:offset)).to be == ic_offsets(topic, wanted)
        # partition p holds records p, p+3, ...: the first ones at or after 12.5 s are 15, 13 and 14
        expect(found.values.map(&:offset)).to be == [5, 4, 4]
        expect(consumer.offsets_for_times({tps.first => 1_700_000_000_000 + 99_000_000})[tps.first]).to be == nil
        consumer.close
      end
    end

    it "consumes three partitions concurrently from one consumer with per-partition order" do
      topic = ic_topic("m6a-concurrent", 3)
      per = 3000
      Sync do |task|
        producers = 3.times.map do |p|
          task.async do
            producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
            per.times {|i| producer.produce(topic, "#{p}:#{i}", partition: p)}
            producer.close
          end
        end
        consumer = ic_consumer
        consumer.assign(ic_tps(topic, 3))
        records = ic_drain(consumer, per * 3, max_records: 200)
        producers.each(&:wait)
        consumer.close
        expect(records.size).to be == per * 3
        3.times do |p|
          mine = records.select {|r| r.partition == p}
          expect(mine.map(&:offset)).to be == (0...per).to_a
          expect(mine.map(&:value)).to be == (0...per).map {|i| "#{p}:#{i}"}
        end
      end
    end

    it "keeps memory bounded for a slow poller (backpressure) and still delivers everything" do
      topic = ic_topic("m6a-pressure", 3)
      count = 6000
      # small batches: a Fetch always returns whole batches, so batch size bounds how far a response can overshoot
      ic_produce(topic, count, partitions: ->(i) {i % 3}, max_batch_bytes: 8000) {|i| "payload-#{i}-" + "x" * 200}
      Sync do
        consumer = ic_consumer(max_buffered_records: 300, max_buffered_bytes: 200_000, max_partition_fetch_bytes: 20_000)
        consumer.assign(ic_tps(topic, 3))
        got = []
        peak_records = 0
        peak_bytes = 0
        deadline = ic_clock + 60
        while got.size < count && ic_clock < deadline
          positions = consumer.fetcher.positions
          peak_records = [peak_records, positions.buffered_records].max
          peak_bytes = [peak_bytes, positions.buffered_bytes].max
          got.concat(consumer.poll(timeout: 1, max_records: 20))
          sleep 0.001 # a slow consumer
        end
        consumer.close
        expect(got.size).to be == count
        3.times do |p|
          expect(got.select {|r| r.partition == p}.map(&:offset)).to be == (0...(count / 3)).to_a
        end
        puts "  backpressure smoke: peak buffered #{peak_records} records / #{peak_bytes} bytes " \
          "(limits 300 / 200000 plus one response)"
        expect(peak_records).to be < 300 + 3 * 120
        expect(peak_bytes).to be < 200_000 + 3 * 20_000 * 3
      end
    end

    it "reports a throughput number for 200k small records" do
      topic = ic_topic("m6a-throughput", 3)
      count = 200_000
      Sync do
        producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.02)
        started = ic_clock
        count.times {|i| producer.produce(topic, "value-#{i}", key: "k#{i % 100}")}
        producer.flush
        produced = ic_clock - started
        producer.close
        consumer = ic_consumer
        consumer.assign(ic_tps(topic, 3))
        started = ic_clock
        total = 0
        bytes = 0
        while total < count && ic_clock - started < 120
          records = consumer.poll(timeout: 2, max_records: 1000)
          total += records.size
          bytes += records.sum {|r| r.value.bytesize}
        end
        consumed = ic_clock - started
        consumer.close
        puts "  throughput smoke: produced #{count} in #{produced.round(2)}s (#{(count / produced).round} rec/s), " \
          "consumed #{total} in #{consumed.round(2)}s (#{(total / consumed).round} rec/s)"
        expect(total).to be == count
      end
    end

    if IC_CONTAINER
      it "never returns control records and honours read_committed (perf-test transactions, one killed mid-transaction)" do
        topic = ic_topic("m6a-txn", 1)
        # The perf test commits a transaction every 200 ms; it is killed in the middle of one with a short
        # transaction timeout, so the broker's coordinator aborts that transaction by itself.
        perf = Thread.new do
          ic_cli("kafka-producer-perf-test.sh", "--topic", topic, "--num-records", "1000000",
            "--throughput", "300", "--transactional-id", ic_unique("m6a-tx"), "--transaction-duration-ms", "200",
            "--payload-monotonic", "--producer-props", "bootstrap.servers=localhost:9092",
            "transaction.timeout.ms=3000", allow_failure: true)
        end
        sleep 6
        system("docker", "exec", IC_CONTAINER, "pkill", "-9", "-f", "ProducerPerformance", out: File::NULL, err: File::NULL)
        perf.join(20)
        # wait until the open transaction is aborted: the last stable offset catches up with the end offset
        Sync do
          probe = ic_consumer(isolation_level: :read_committed)
          settled = false
          deadline = ic_clock + 40
          until settled || ic_clock > deadline
            settled = probe.end_offsets([TP[topic, 0]]) == ic_offsets(topic, -1)
            sleep 1 unless settled
          end
          probe.close
          expect(settled).to be == true
        end
        end_offset = ic_offsets(topic, -1)[TP[topic, 0]]
        Sync do
          uncommitted = ic_consumer(isolation_level: :read_uncommitted)
          committed = ic_consumer(isolation_level: :read_committed)
          [uncommitted, committed].each {|c| c.assign([TP[topic, 0]])}
          all = []
          deadline = ic_clock + 30
          while ic_clock < deadline
            all.concat(uncommitted.poll(timeout: 1, max_records: 5000))
            break if uncommitted.position(TP[topic, 0]) >= end_offset
          end
          safe = []
          deadline = ic_clock + 30
          while ic_clock < deadline
            safe.concat(committed.poll(timeout: 1, max_records: 5000))
            break if committed.position(TP[topic, 0]) >= end_offset
          end
          expect(uncommitted.position(TP[topic, 0])).to be == end_offset # positions pass over every marker
          expect(committed.position(TP[topic, 0])).to be == end_offset
          uncommitted.close
          committed.close
          markers = end_offset - all.size # offsets that hold no record: transaction markers
          dump = ic_cli("kafka-dump-log.sh", "--files", "/tmp/kafka-logs/#{topic}-0/00000000000000000000.log",
            "--print-data-log")
          aborts = dump.scan("endTxnMarker: ABORT").size
          commits = dump.scan("endTxnMarker: COMMIT").size
          puts "  transactions: #{all.size} records visible to read_uncommitted, #{safe.size} to read_committed, " \
            "#{markers} control offsets (#{commits} commit and #{aborts} abort markers per kafka-dump-log)"
          expect(markers).to be == commits + aborts
          expect(all.map(&:offset)).to be == all.map(&:offset).sort.uniq
          expect(safe.size).to be <= all.size
          if aborts.positive?
            expect(safe.size).to be < all.size
            values = all.map {|r| Integer(r.value)}
            expect(values).to be == values.sort
            lost = all.map(&:value) - safe.map(&:value)
            expect(lost).not.to be(:empty?)
          end
          theirs = ic_console(topic, safe.size, isolation: "read_committed", idle_ms: 20_000)
          expect(theirs.map {|r| r[:value]}).to be == safe.map(&:value)
          expect(theirs.map {|r| r[:offset]}).to be == safe.map(&:offset)
        end
      end

      it "reads a compacted topic: holes in the offsets, the same records as the console consumer" do
        topic = ic_topic("m6a-compact", 1, "cleanup.policy" => "compact", "segment.ms" => 100,
          "min.cleanable.dirty.ratio" => 0.01, "min.compaction.lag.ms" => 0, "delete.retention.ms" => 100)
        produced = 0
        Sync do
          producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
          # Round r rewrites the first `size` keys; the last round stays in the active segment, which is never
          # cleaned, so the earlier rounds lose exactly the keys a later round rewrote: interior holes.
          [20, 10, 5, 3].each_with_index do |size, round|
            size.times {|i| producer.produce(topic, "round-#{round}", key: "key-#{i}", partition: 0)}
            produced += size
            producer.flush
            sleep 0.4 # lets the segment roll so the next round starts a new one
          end
          producer.close
          consumer = ic_consumer
          consumer.assign([TP[topic, 0]])
          compacted = false
          records = []
          # The cleaner works segment by segment, so a first pass may only have removed a prefix (leading hole) or the
          # tail; wait for a pass that left a hole between two records, which is what the consumer has to step over.
          interior_hole = ->(recs) {recs.map(&:offset).each_cons(2).any? {|a, b| b > a + 1}}
          deadline = ic_clock + 45
          until compacted || ic_clock > deadline
            consumer.seek_to_beginning(TP[topic, 0])
            records = ic_drain(consumer, produced, seconds: 3)
            compacted = records.size < produced && interior_hole.call(records)
            sleep 1 unless compacted
          end
          if compacted
            offsets = records.map(&:offset)
            expect(offsets).to be == offsets.sort
            expect(interior_hole.call(records)).to be == true
            expect(consumer.position(TP[topic, 0])).to be == produced # the position passes the compacted tail
            theirs = ic_console(topic, records.size)
            expect(theirs.map {|r| [r[:offset], r[:key], r[:value]]}).to be == records.map {|r| [r.offset, r.key, r.value]}
            puts "  compaction: #{records.size} of #{produced} records left, offsets #{offsets.inspect}"
          else
            puts "  compaction did not finish within 45 s; compacted-topic check skipped"
          end
          consumer.close
        end
      end
    end

    if IC_CONTAINER && ENV["KAFKA_RESTART_TEST"]
      it "resumes without loss or duplicates when the broker restarts in the middle of consuming" do
        topic = ic_topic("m6a-restart", 3)
        count = 30_000
        ic_produce(topic, count, partitions: ->(i) {i % 3}) {|i| "r#{i}"}
        restarter = nil
        got_at_restart = nil
        got = []
        stall = 0.0
        Sync do
          consumer = ic_consumer(retry_backoff: 0.1, retry_backoff_max: 1.0, max_partition_fetch_bytes: 16_384,
            max_buffered_records: 500)
          consumer.assign(ic_tps(topic, 3))
          started = ic_clock
          last_data = started
          while got.size < count && ic_clock - started < 120
            records = consumer.poll(timeout: 1, max_records: 50)
            unless records.empty?
              stall = [stall, ic_clock - last_data].max
              last_data = ic_clock
              got.concat(records)
            end
            if got.size >= 3000 && restarter.nil?
              restarter = Thread.new {system("docker", "restart", "-t", "2", IC_CONTAINER, out: File::NULL, err: File::NULL)}
            end
            got_at_restart ||= got.size if restarter && !restarter.alive?
            sleep 0.02 if restarter # slow enough that the restart happens in the middle of the data
          end
          consumer.close
        end
        restarted = restarter&.value
        ic_wait_ready
        # The restart really happened in the middle of the data: `docker restart` succeeded and was over before the
        # consumer had everything. (Not a minimum gap: a 4.4 broker restarts in under a second, see the printed gap.)
        expect(restarted).to be == true
        expect(got_at_restart).not.to be_nil
        expect(got_at_restart).to be < count
        expect(got.size).to be == count
        3.times do |p|
          offsets = got.select {|r| r.partition == p}.map(&:offset)
          expect(offsets).to be == (0...(count / 3)).to_a
        end
        puts "  restart: #{got.size} records, no loss, no duplicates, longest gap without data #{stall.round(2)}s"
      end
    end
  end
end
