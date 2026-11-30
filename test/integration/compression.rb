# frozen_string_literal: true

# Compression interop against a real Kafka broker and the Java client (B-07, B-44): snappy, lz4 and zstd written by
# our producer and read by kafka-console-consumer.sh, written by kafka-console-producer.sh and read by our consumer,
# plus the stored batch codec as kafka-dump-log.sh reports it. Needs KAFKA_CONTAINER (the broker's container) and the
# codec gems (snappy, extlz4, zstd-ruby). Inert unless KAFKA_BOOTSTRAP is set (see broker.rb).
require "open3"
require "tmpdir"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"] && ENV["KAFKA_CONTAINER"]

  ICO_CONTAINER = ENV["KAFKA_CONTAINER"]
  ICO_CLI = "/opt/kafka/bin"
  ICO_LOG_DIR = ENV.fetch("KAFKA_LOG_DIR", "/tmp/kafka-logs")

  def ico_cli(tool, *args, stdin: "")
    out, err, status = Open3.capture3("docker", "exec", "-i", ICO_CONTAINER, "#{ICO_CLI}/#{tool}", *args, stdin_data: stdin)
    raise "#{tool} failed (#{status.exitstatus}): #{err}" unless status.success?
    out
  end

  def ico_producer(**options) = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, **options)

  def ico_topic(codec)
    name = "compression-#{codec}-#{Process.pid}-#{rand(1_000_000)}"
    Sync do
      cluster = it_cluster
      cluster.refresh_metadata!
      topic = IT_MESSAGES::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: 1, replication_factor: 1)
      request = IT_MESSAGES::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000)
      cluster.request(cluster.brokers.first.node_id, request).topics.each do |result|
        IT::Errors.raise_for(result.error_code, "CreateTopics #{result.name}")
      end
      cluster.close
    end
    name
  end

  # Values of about `size` bytes: a mix of compressible text and (hex) noise so the codecs have real work.
  def ico_values(count, size, seed)
    rng = Random.new(seed)
    Array.new(count) do |i|
      head = "v#{i}-"
      body = (i.even? ? "the quick brown fox jumps over the lazy dog " * (size / 44 + 1) : rng.bytes(size / 2).unpack1("H*"))
      (head + body)[0, size]
    end
  end

  def ico_console_values(topic, count)
    out = ico_cli("kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic,
      "--from-beginning", "--timeout-ms", "30000", "--max-messages", count.to_s)
    out.lines(chomp: true)
  end

  # Batches of partition 0's first segment as kafka-dump-log.sh prints them: [{"compresscodec" => "zstd", "count" => "5", ...}].
  def ico_batches(topic)
    out = ico_cli("kafka-dump-log.sh", "--files", "#{ICO_LOG_DIR}/#{topic}-0/00000000000000000000.log")
    out.each_line.filter_map {|line| line.scan(/(\w+): (\S+)/).to_h if line.start_with?("baseOffset:")}
  end

  # The segment bytes decoded by our own batch decoder.
  def ico_segment_batches(topic)
    Dir.mktmpdir("async-kafka-compression") do |dir|
      remote = "#{ICO_LOG_DIR}/#{topic}-0/00000000000000000000.log"
      system("docker", "cp", "#{ICO_CONTAINER}:#{remote}", dir, exception: true, out: File::NULL, err: File::NULL)
      result = IT::RecordBatch.decode_all(File.binread(File.join(dir, "00000000000000000000.log")))
      expect(result[:partial]).to be == false
      result[:batches]
    end
  end

  describe "compression interop with the Java tools (#{IT_BOOTSTRAP})" do
    %w[snappy lz4 zstd].each do |codec|
      it "#{codec}: records our producer wrote are read by kafka-console-consumer.sh and stored with that codec" do
        topic = ico_topic(codec)
        values = ico_values(40, 1000, 1) + ico_values(5, 64 * 1024, 2) + ["", "x"]
        Sync do
          producer = ico_producer(compression: codec.to_sym, linger: 0.2)
          handles = values.map {|v| producer.produce(topic, v, partition: 0)}
          producer.flush(timeout: 30)
          handles.each {|h| h.wait(timeout: 30)}
          producer.close
        end
        expect(ico_console_values(topic, values.size)).to be == values
        batches = ico_batches(topic)
        expect(batches.map {|b| b["compresscodec"]}.uniq).to be == [codec]
        expect(batches.sum {|b| b["count"].to_i}).to be == values.size
        ours = ico_segment_batches(topic)
        expect(ours.map(&:compression).uniq).to be == [codec.to_sym]
        expect(ours.flat_map {|b| b.records.map(&:value)}).to be == values
      end

      it "#{codec}: a batch of several hundred KB written by our producer is read by the Java console consumer" do
        topic = ico_topic(codec)
        values = ico_values(600, 1000, 3)
        Sync do
          producer = ico_producer(compression: codec.to_sym, linger: 1.0)
          handles = values.map {|v| producer.produce(topic, v, partition: 0)}
          producer.flush(timeout: 30)
          handles.each {|h| h.wait(timeout: 30)}
          producer.close
        end
        batches = ico_batches(topic)
        expect(batches.map {|b| b["compresscodec"]}.uniq).to be == [codec]
        expect(batches.map {|b| b["size"].to_i}.max).to be > 100_000
        expect(ico_console_values(topic, values.size)).to be == values
      end

      it "#{codec}: records kafka-console-producer.sh wrote (one large batch) are read by our consumer" do
        topic = ico_topic(codec)
        values = ico_values(700, 1000, 4)
        ico_cli("kafka-console-producer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic,
          "--compression-codec", codec, "--producer-property", "linger.ms=3000",
          "--producer-property", "batch.size=2000000", stdin: values.join("\n") + "\n")
        batches = ico_batches(topic)
        expect(batches.map {|b| b["compresscodec"]}.uniq).to be == [codec]
        expect(batches.map {|b| b["size"].to_i}.max).to be > 100_000

        records = []
        Sync do
          consumer = IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, auto_offset_reset: :earliest)
          consumer.assign([Async::Kafka::TopicPartition[topic, 0]])
          deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
          while records.size < values.size && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
            records.concat(consumer.poll(timeout: 1.0))
          end
          consumer.close
        end
        expect(records.map(&:value)).to be == values
        expect(records.map(&:offset)).to be == (0...values.size).to_a
      end

      it "#{codec}: random-payload batches from kafka-producer-perf-test.sh decode" do
        topic = ico_topic(codec)
        ico_cli("kafka-producer-perf-test.sh", "--topic", topic, "--num-records", "400", "--record-size", "1000",
          "--throughput", "-1", "--producer-props", "bootstrap.servers=localhost:9092", "compression.type=#{codec}",
          "linger.ms=1000", "batch.size=1000000")
        expect(ico_batches(topic).map {|b| b["compresscodec"]}.uniq).to be == [codec]
        ours = ico_segment_batches(topic)
        expect(ours.sum {|b| b.records.size}).to be == 400
        expect(ours.flat_map {|b| b.records.map {|r| r.value.bytesize}}.uniq).to be == [1000]
      end
    end
  end
end
