# frozen_string_literal: true

# Producer integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see broker.rb).
#
# Read-back goes through the broker's own CLI tools inside its Docker container, so the checks that need them
# only run when KAFKA_CONTAINER names that container (for the repo's docker-compose.yml:
# KAFKA_CONTAINER=$(docker compose ps -q kafka)). Without it only the client-side checks run.
# KAFKA_LOG_DIR (default /tmp/kafka-logs, the apache/kafka image's) says where the segments live.
# The broker restart test additionally needs KAFKA_RESTART_TEST=1 because it restarts the container.
require "open3"
require "tmpdir"
require "fileutils"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  IT_CONTAINER = ENV["KAFKA_CONTAINER"]
  IT_LOG_DIR = ENV.fetch("KAFKA_LOG_DIR", "/tmp/kafka-logs")
  IT_CLI = "/opt/kafka/bin"

  def it_cli(tool, *args)
    out, err, status = Open3.capture3("docker", "exec", IT_CONTAINER, "#{IT_CLI}/#{tool}", *args)
    raise "#{tool} failed (#{status.exitstatus}): #{err}" unless status.success?
    out
  end

  def it_unique_topic(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  def it_create_topic(name, partitions)
    Sync do
      cluster = it_cluster
      cluster.refresh_metadata!
      topic = IT_MESSAGES::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
        replication_factor: 1)
      request = IT_MESSAGES::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000)
      cluster.request(cluster.brokers.first.node_id, request).topics.each do |result|
        IT::Errors.raise_for(result.error_code, "CreateTopics #{result.name}")
      end
      cluster.close
    end
    name
  end

  # B-11: a topic created milliseconds before an acks=0 Produce can lose records (the broker has no leader for the
  # partition yet and acks=0 gets no error back). Waits, bounded, until a ListOffsets succeeds for every partition.
  def it_wait_partitions_ready(topic, partitions, seconds: 15)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
    Sync do
      consumer = IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, api_timeout: 2)
      begin
        tps = partitions.times.map {|p| IT::TopicPartition.new(topic, p)}
        loop do
          consumer.end_offsets(tps)
          break
        rescue IT::Error
          raise if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          sleep 0.2
        end
      ensure
        consumer.close
      end
    end
  end

  def it_producer(**options)
    IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, **options)
  end

  # Reads `count` records with the broker's console consumer: [{partition:, offset:, headers:, key:, value:}].
  def it_consume(topic, count, idle_ms: 20_000)
    out = it_cli("kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic,
      "--from-beginning", "--property", "print.key=true", "--property", "print.headers=true",
      "--property", "print.partition=true", "--property", "print.offset=true", "--timeout-ms", idle_ms.to_s,
      "--max-messages", count.to_s)
    out.lines(chomp: true).filter_map do |line|
      next unless line.start_with?("Partition:")
      partition, offset, headers, key, value = line.split("\t", 5)
      {partition: partition.delete_prefix("Partition:").to_i, offset: offset.delete_prefix("Offset:").to_i,
       headers: headers == "NO_HEADERS" ? {} : headers.split(",").to_h {|h| h.split(":", 2)},
       key: key == "null" ? nil : key, value: value}
    end
  end

  # Copies a partition's first segment out of the container into a fresh temp dir and returns
  # [path of the copy, kafka-dump-log's parsed batches]. Our own decoder reads the same bytes elsewhere.
  def it_segment(topic, partition)
    remote = "#{IT_LOG_DIR}/#{topic}-#{partition}/00000000000000000000.log"
    dir = Dir.mktmpdir("async-kafka-segment")
    system("docker", "cp", "#{IT_CONTAINER}:#{remote}", dir, exception: true, out: File::NULL, err: File::NULL)
    [File.join(dir, "00000000000000000000.log"), it_dump(remote)]
  end

  def it_dump(remote)
    out = it_cli("kafka-dump-log.sh", "--files", remote, "--print-data-log")
    batches = []
    out.each_line do |line|
      if line.start_with?("baseOffset:")
        batches << line.scan(/(\w+): (\S+)/).to_h.merge("records" => [])
      elsif line.start_with?("| offset:")
        batches.last["records"] << {
          offset: line[/offset: (\d+)/, 1].to_i, sequence: line[/sequence: (-?\d+)/, 1].to_i,
          key: line[/key: (\S+)/, 1], payload: line[/payload: (.*)$/, 1]
        }
      end
    end
    batches
  end

  describe "Async::Kafka::Producer against a real broker (#{IT_BOOTSTRAP})" do
    it "delivers keyed and keyless records with headers and returns the broker's partition and offsets" do
      topic = it_create_topic(it_unique_topic("m5-basic"), 3)
      reports = {}
      Sync do
        producer = it_producer(linger: 0.005)
        handles = 60.times.map {|i| ["keyed-#{i}", producer.produce(topic, "kv-#{i}", key: "key-#{i}", headers: {"n" => i.to_s, "src" => "t"})]}
        handles += 30.times.map {|i| ["keyless-#{i}", producer.produce(topic, "nv-#{i}", headers: {"n" => i.to_s})]}
        handles.each {|id, handle| reports[id] = handle.wait(timeout: 30)}
        expect(producer.idempotent?).to be == true
        producer.close
      end
      expect(reports.values.map(&:partition).uniq.sort).to be == [0, 1, 2]
      expect(reports.values.map {|r| r.offset}.all? {|o| o >= 0}).to be == true
      60.times do |i|
        expect(reports["keyed-#{i}"].partition).to be == IT::Partitioner::Murmur2.partition("key-#{i}", 3)
      end

      next unless IT_CONTAINER
      records = it_consume(topic, 90)
      expect(records.size).to be == 90
      by_value = records.to_h {|r| [r[:value], r]}
      60.times do |i|
        r = by_value["kv-#{i}"]
        expect([r[:key], r[:headers]]).to be == ["key-#{i}", {"n" => i.to_s, "src" => "t"}]
        expect([r[:partition], r[:offset]]).to be == [reports["keyed-#{i}"].partition, reports["keyed-#{i}"].offset]
      end
      30.times do |i|
        r = by_value["nv-#{i}"]
        expect([r[:key], r[:headers]]).to be == [nil, {"n" => i.to_s}]
        expect([r[:partition], r[:offset]]).to be == [reports["keyless-#{i}"].partition, reports["keyless-#{i}"].offset]
      end
    end

    it "puts keyed records on the same partitions as the Java client (console producer, default partitioner)" do
      next unless IT_CONTAINER
      topic = it_create_topic(it_unique_topic("m5-java"), 6)
      keys = (0..29).map {|i| "key-#{i}"} + %w[user-42 order-1000 abc]
      input = keys.map {|k| "#{k}:v-#{k}\n"}.join
      _out, _err, status = Open3.capture3("docker", "exec", "-i", IT_CONTAINER, "#{IT_CLI}/kafka-console-producer.sh",
        "--bootstrap-server", "localhost:9092", "--topic", topic, "--property", "parse.key=true",
        "--property", "key.separator=:", stdin_data: input)
      expect(status.success?).to be == true
      java = it_consume(topic, keys.size).to_h {|r| [r[:key], r[:partition]]}
      expect(java.size).to be == keys.size

      ours = {}
      other = it_unique_topic("m5-ours")
      it_create_topic(other, 6)
      Sync do
        producer = it_producer
        handles = keys.to_h {|k| [k, producer.produce(other, "v-#{k}", key: k)]}
        handles.each {|k, h| ours[k] = h.wait(timeout: 30).partition}
        producer.close
      end
      expect(ours).to be == java
      expect(ours).to be == keys.to_h {|k| [k, IT::Partitioner::Murmur2.partition(k, 6)]}
    end

    [
      {name: "idempotent acks=all", options: {}, idempotent: true},
      {name: "idempotent gzip", options: {compression: :gzip}, idempotent: true, codec: "gzip"},
      {name: "non-idempotent acks=all", options: {idempotent: false}, idempotent: false},
      {name: "acks=1", options: {acks: 1, idempotent: false}, idempotent: false},
      {name: "acks=0", options: {acks: 0, idempotent: false}, idempotent: false, offsets: false}
    ].each do |scenario|
      it "stores the batches the way the broker's own tools see them: #{scenario[:name]}" do
        topic = it_create_topic(it_unique_topic("m5-dump"), 2)
        it_wait_partitions_ready(topic, 2)
        reports = []
        Sync do
          producer = it_producer(linger: 0.02, **scenario[:options])
          expect(producer.idempotent?).to be == scenario[:idempotent]
          3.times do |round|
            handles = 40.times.map {|i| producer.produce(topic, "r#{round}-#{i}-" + ("z" * 50), key: "k#{i % 5}")}
            reports.concat(handles.map {|h| h.wait(timeout: 30)})
            producer.flush(timeout: 30)
          end
          producer.close
        end
        expect(reports.size).to be == 120
        expect(reports.map(&:offset).all?(-1)).to be == true if scenario[:offsets] == false
        next unless IT_CONTAINER

        # acks=0 is fire and forget: give the broker a moment before reading back
        records = it_consume(topic, 120)
        expect(records.size).to be == 120
        (0..1).each do |partition|
          segment_path, dumped = it_segment(topic, partition)
          expect(dumped.sum {|b| b["records"].size}).to be == records.count {|r| r[:partition] == partition}

          ours = IT::RecordBatch.decode_all(File.binread(segment_path))
          expect(ours[:partial]).to be == false
          expect(ours[:batches].size).to be == dumped.size
          expect(ours[:batches].map(&:base_sequence)).to be == dumped.map {|b| b["baseSequence"].to_i}
          expect(ours[:batches].map(&:producer_id)).to be == dumped.map {|b| b["producerId"].to_i}

          if scenario[:idempotent]
            expect(dumped.map {|b| b["producerId"].to_i}.all? {|id| id >= 0}).to be == true
            expect(dumped.map {|b| b["producerId"]}.uniq.size).to be == 1
            expect(dumped.first["baseSequence"].to_i).to be == 0
            dumped.each_cons(2) do |a, b|
              expect(b["baseSequence"].to_i).to be == a["baseSequence"].to_i + a["count"].to_i # contiguous
              expect(b["baseOffset"].to_i).to be == a["lastOffset"].to_i + 1
            end
            expect(dumped.flat_map {|b| b["records"].map {|r| r[:sequence]}}).to be == (0...dumped.sum {|b| b["records"].size}).to_a
          else
            expect(dumped.map {|b| [b["producerId"].to_i, b["baseSequence"].to_i]}.uniq).to be == [[-1, -1]]
          end
          expect(dumped.map {|b| b["compresscodec"]}.uniq).to be == [scenario[:codec] || "none"]
          expect(ours[:batches].map(&:compression).uniq).to be == [(scenario[:codec] || "none").to_sym]
          if scenario[:offsets] != false
            mine = reports.select {|r| r.partition == partition}.map(&:offset).sort
            expect(mine).to be == (0...mine.size).to_a
            expect(mine.last).to be == dumped.last["lastOffset"].to_i
          end
          FileUtils.rm_rf(File.dirname(segment_path))
        end
      end
    end

    it "keeps per-partition order with many concurrent producing fibers and reports throughput" do
      topic = it_create_topic(it_unique_topic("m5-load"), 3)
      fibers = 20
      per_fiber = 500
      reports = nil
      elapsed = nil
      resets = nil
      Sync do |task|
        producer = it_producer(linger: 0.005)
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        workers = fibers.times.map do |f|
          task.async do
            per_fiber.times.map {|i| producer.produce(topic, "f#{f}-#{i}", key: "fiber-#{f}")}
          end
        end
        handles = workers.flat_map(&:wait)
        reports = handles.map {|h| h.wait(timeout: 60)}
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        resets = producer.instance_variable_get(:@idempotence).resets_total
        producer.close
      end
      total = fibers * per_fiber
      rate = (total / elapsed).round
      puts "  throughput smoke: #{total} records in #{elapsed.round(2)}s = #{rate} records/s (idempotent, acks=all, 3 partitions)"
      expect(reports.size).to be == total
      expect(resets).to be == 0
      fibers.times do |f|
        mine = reports.select.with_index {|_, n| n / per_fiber == f}
        expect(mine.map(&:partition).uniq.size).to be == 1
        expect(mine.map(&:offset)).to be == mine.map(&:offset).sort # increasing within the fiber's partition
      end
      next unless IT_CONTAINER
      records = it_consume(topic, total, idle_ms: 30_000)
      expect(records.size).to be == total
      fibers.times do |f|
        mine = records.select {|r| r[:value].start_with?("f#{f}-")}.sort_by {|r| r[:offset]}
        expect(mine.map {|r| r[:value]}).to be == per_fiber.times.map {|i| "f#{f}-#{i}"}
      end
    end

    it "fails produce to a topic that does not exist with a clear error after metadata_wait" do
      Sync do
        producer = it_producer(metadata_wait: 1.0)
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = begin
          producer.produce(it_unique_topic("m5-missing"), "v")
        rescue IT::Error => e
          e
        end
        expect(error).to be_a(IT::Errors::UnknownTopicOrPartition)
        expect(error.message).to be(:include?, "never auto-creates")
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 5
        producer.close
      end
    end

    it "rejects a record the broker's message size limit would refuse, per record, and keeps working" do
      topic = it_create_topic(it_unique_topic("m5-big"), 1)
      Sync do
        producer = it_producer(max_batch_bytes: 5_000_000, max_message_bytes: 5_000_000)
        big = producer.produce(topic, "x" * 2_000_000)
        error = begin
          big.wait(timeout: 30)
        rescue IT::Error => e
          e
        end
        expect(error).to be_a(IT::Errors::MessageTooLarge)
        expect(producer.produce_sync(topic, "small", timeout: 30).offset).to be == 0
        producer.close
      end
    end

    if ENV["KAFKA_RESTART_TEST"] && IT_CONTAINER
      it "delivers every record exactly once when the broker restarts in the middle (idempotence)" do
        topic = it_create_topic(it_unique_topic("m5-restart"), 3)
        clock = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
        sent = 0
        reports = []
        latencies = []
        resets = nil
        restarter = nil
        Sync do
          producer = it_producer(linger: 0.005, delivery_timeout: 90, request_timeout: 10, retry_backoff_max: 1.0)
          handles = []
          started = clock.call
          # Produce at about 200 records/s until the restart is over and some more have gone through.
          loop do
            i = sent
            at = clock.call
            handles << producer.produce(topic, "n-#{i}", key: "key-#{i % 7}") {|_handle| latencies << clock.call - at}
            sent += 1
            restarter = Thread.new {system("docker", "restart", "-t", "2", IT_CONTAINER, out: File::NULL, err: File::NULL)} if sent == 200
            break if restarter && !restarter.alive? && sent >= 400 || clock.call - started > 60
            sleep 0.005
          end
          reports = handles.map {|h| h.wait(timeout: 80)}
          resets = producer.instance_variable_get(:@idempotence).resets_total
          producer.close
        end
        restarter.join
        stall = latencies.max
        puts "  restart test: #{sent} records delivered, slowest took #{stall.round(2)}s, producer id resets: #{resets}"
        expect(reports.size).to be == sent
        expect(stall).to be > 1.0 # the restart really interrupted the flow
        records = it_consume(topic, sent, idle_ms: 30_000)
        expect(records.size).to be == sent
        expect(records.map {|r| r[:value]}.sort).to be == sent.times.map {|i| "n-#{i}"}.sort # each exactly once
        expect(records.group_by {|r| r[:partition]}.values.all? {|rs| rs.map {|r| r[:offset]} == rs.map {|r| r[:offset]}.sort}).to be == true
        expect(resets).to be == 0
      end
    end
  end
end
