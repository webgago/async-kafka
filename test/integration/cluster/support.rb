# frozen_string_literal: true

# Shared by the cluster integration tests (test/integration/cluster/*.rb). Defines nothing unless KAFKA_CLUSTER is set.
#
# They need the three-broker environment of test/integration/cluster/docker-compose.yml (brokers 1-3 with racks r1-r3,
# advertised on localhost:19092/29092/39092, containers kafka-cluster-b1..b3) and stop and start those containers.
# `rake test:integration:cluster` runs each file in its own process; every test leaves all three brokers running.
require "open3"
require "async/kafka"

if ENV["KAFKA_CLUSTER"]
  IT = Async::Kafka unless defined?(IT)
  IT_MESSAGES = Async::Kafka::Protocol::Messages unless defined?(IT_MESSAGES)
  TP = Async::Kafka::TopicPartition unless defined?(TP)

  CL_PORTS = {1 => 19092, 2 => 29092, 3 => 39092}.freeze
  CL_RACKS = {1 => "r1", 2 => "r2", 3 => "r3"}.freeze
  CL_BOOTSTRAP = CL_PORTS.values.map {|port| "localhost:#{port}"}.join(",").freeze
  CL_INTERNAL = (1..3).map {|n| "broker#{n}:9094"}.join(",").freeze

  # Records what a client logs (Console's interface: warn(subject, *message)).
  class ClLogger
    attr_reader :lines

    def initialize = @lines = []

    %i[debug info warn error fatal].each do |level|
      define_method(level) do |*args, **_, &block|
        @lines << [level, args.map(&:to_s).join(" ")]
        block&.call
      end
    end

    def warnings = @lines.select {|level, _| level == :warn}.map(&:last)
  end

  # Records every request sent over every connection: [port, request class name]. Metadata and Fetch counts are what the
  # tests look at.
  module ClRequestLog
    LOG = []
    MUTEX = Mutex.new

    def request(message, **options)
      MUTEX.synchronize {LOG << [port, message.class.name.split("::").last]}
      super
    end

    def self.install = (Async::Kafka::Connection.prepend(self) unless Async::Kafka::Connection < self)
    def self.clear = MUTEX.synchronize {LOG.clear}
    def self.count(name, port = nil) = MUTEX.synchronize {LOG.count {|p, n| n == name && (port.nil? || p == port)}}
  end

  # Records every Fetch request: [port, session id, session epoch, topic ids]. A request with a session epoch above 0 is an
  # incremental one (KIP-227); epoch 0 opens a session (a full request), -1 closes one.
  module ClFetchLog
    LOG = []
    MUTEX = Mutex.new

    def request(message, **options)
      if message.is_a?(Async::Kafka::Protocol::Messages::FetchRequest)
        entry = [port, message.session_id, message.session_epoch, (message.topics || []).map(&:topic_id)]
        MUTEX.synchronize {LOG << entry}
      end
      super
    end

    def self.install = (Async::Kafka::Connection.prepend(self) unless Async::Kafka::Connection < self)
    def self.clear = MUTEX.synchronize {LOG.clear}
    def self.entries = MUTEX.synchronize {LOG.dup}
    def self.incremental(ports = nil) = entries.select {|port, _, epoch, _| epoch.positive? && (ports.nil? || ports.include?(port))}
    def self.full(ports = nil) = entries.select {|port, _, epoch, _| epoch.zero? && (ports.nil? || ports.include?(port))}
  end

  def cl_container(node) = "kafka-cluster-b#{node}"

  def cl_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def cl_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  def cl_docker(*args)
    out, err, status = Open3.capture3("docker", *args)
    raise "docker #{args.join(" ")} failed: #{err}" unless status.success?
    out
  end

  # A Kafka CLI tool inside a running broker container, talking to the brokers over their internal addresses.
  def cl_cli(tool, *args, via: nil)
    via ||= (1..3).find {|n| cl_running?(n)} or raise "no broker container is running"
    cl_docker("exec", cl_container(via), "/opt/kafka/bin/#{tool}", "--bootstrap-server", CL_INTERNAL, *args)
  end

  def cl_running?(node)
    Open3.capture2("docker", "inspect", "-f", "{{.State.Running}}", cl_container(node)).first.strip == "true"
  end

  def cl_stop(node) = cl_docker("stop", "-t", "30", cl_container(node))

  def cl_start(node) = cl_docker("start", cl_container(node))

  # Runs the block (a docker command) in a thread, so the reactor keeps serving the clients meanwhile; returns the thread.
  def cl_async(&block) = Thread.new {block.call}.tap {|t| t.report_on_exception = false}

  # Metadata of one topic, freshly fetched through any live broker.
  def cl_topic(name)
    Sync do
      cluster = IT::Cluster.new(bootstrap_servers: CL_BOOTSTRAP)
      begin
        cluster.refresh_metadata!(topics: [name], force: true)
        cluster.topic(name)
      ensure
        cluster.close
      end
    end
  end

  def cl_partition(topic, partition = 0) = cl_topic(topic)&.partition(partition)

  # Polls the block (bounded) until it returns something truthy.
  def cl_wait(what, seconds: 90, every: 0.5)
    deadline = cl_clock + seconds
    last = nil
    loop do
      begin
        value = yield
        return value if value
      rescue IT::Error => e
        last = e
      end
      raise "timed out after #{seconds}s waiting for #{what}#{last && " (last error: #{last.message})"}" if cl_clock > deadline
      sleep every
    end
  end

  # Waits until the partition has a leader, and (with isr:) exactly that in-sync replica set.
  def cl_wait_partition(topic, partition = 0, isr: nil, leader: nil, seconds: 90)
    cl_wait("#{topic}-#{partition} leader=#{leader.inspect} isr=#{isr.inspect}", seconds: seconds) do
      info = cl_partition(topic, partition)
      info if info&.leader? && info.error_code.zero? && (isr.nil? || info.isr.sort == isr.sort) && (leader.nil? || info.leader == leader)
    end
  end

  def cl_paused?(node)
    Open3.capture2("docker", "inspect", "-f", "{{.State.Paused}}", cl_container(node)).first.strip == "true"
  end

  # Freezes every process of the broker: its sockets stay open and nothing answers (docker pause).
  def cl_pause(node) = cl_docker("pause", cl_container(node))

  def cl_unpause(node) = cl_docker("unpause", cl_container(node))

  def cl_all_running!
    (1..3).each do |n|
      cl_unpause(n) if cl_paused?(n)
      cl_start(n) unless cl_running?(n)
    end
  end

  # Creates a 3-replica topic and waits until every partition has its full ISR.
  def cl_create_topic(prefix, partitions: 1, configs: {})
    cl_all_running!
    name = cl_unique(prefix)
    config_args = configs.flat_map {|k, v| ["--config", "#{k}=#{v}"]}
    cl_wait("the cluster to accept CreateTopics", seconds: 120, every: 2) do
      cl_cli("kafka-topics.sh", "--create", "--topic", name, "--partitions", partitions.to_s, "--replication-factor", "3", *config_args)
    rescue RuntimeError => e
      raise IT::Error, e.message
    end
    partitions.times {|p| cl_wait_partition(name, p, isr: [1, 2, 3])}
    name
  end

  # Brings all three brokers back and waits until every partition of the topic has its full ISR again.
  def cl_restore(topic = nil, partitions: 1)
    cl_all_running!
    partitions.times {|p| cl_wait_partition(topic, p, isr: [1, 2, 3], seconds: 180)} if topic
  end

  def cl_producer(**options) = IT::Producer.new(bootstrap_servers: CL_BOOTSTRAP, **options)

  def cl_consumer(**options) = IT::Consumer.new(bootstrap_servers: CL_BOOTSTRAP, **options)

  # Produces `values` to the topic with a producer of its own and waits for the acknowledgements.
  def cl_produce(topic, values, **options)
    Sync do
      producer = cl_producer(acks: :all, **options)
      handles = producer.produce_many(topic, values.map {|value| {value: value}})
      producer.flush(timeout: 90)
      producer.close
      handles.map {|h| h.wait(timeout: 1)}
    end
  end

  # Every record of the topic, read from the beginning to the end offsets with a fresh consumer.
  def cl_read_all(topic, partitions)
    Sync do
      consumer = cl_consumer(auto_offset_reset: :earliest)
      tps = partitions.times.map {|p| TP[topic, p]}
      consumer.assign(tps)
      ends = consumer.end_offsets(tps)
      records = []
      deadline = cl_clock + 60
      until tps.all? {|tp| consumer.position(tp) >= ends[tp]} || cl_clock > deadline
        records.concat(consumer.poll(timeout: 1.0))
      end
      consumer.close
      records
    end
  end
end
