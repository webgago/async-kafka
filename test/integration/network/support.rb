# frozen_string_literal: true

# Shared by the network fault tests (test/integration/network/*.rb). Defines nothing unless KAFKA_NETWORK is set.
#
# They need the environment of test/integration/network/docker-compose.yml: one broker with a direct listener
# (localhost:9094, advertised as itself) and a proxied one (advertised as localhost:29092, which is where Toxiproxy
# listens), and Toxiproxy's HTTP API on localhost:8474. The tests create the proxy themselves.
require "json"
require "net/http"
require "async/kafka"

if ENV["KAFKA_NETWORK"]
  $stdout.sync = true
  NF = Async::Kafka unless defined?(NF)
  NF_PROXIED = ENV.fetch("NETWORK_PROXIED", "localhost:29092") unless defined?(NF_PROXIED)
  NF_DIRECT = ENV.fetch("NETWORK_DIRECT", "localhost:9094") unless defined?(NF_DIRECT)
  NF_API = URI(ENV.fetch("TOXIPROXY_URL", "http://localhost:8474")) unless defined?(NF_API)
  NF_PARTITIONS = 3 unless defined?(NF_PARTITIONS)

  def nf_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  # A thin client of Toxiproxy's HTTP API for the one proxy "kafka" (0.0.0.0:29092 -> the broker's PROXIED listener).
  # Toxics are added and removed on live connections too, which is what makes mid-run faults possible.
  class NfProxy
    NAME = "kafka"

    def initialize = @toxics = []

    # A clean slate: the proxy exists, is enabled and has no toxics.
    def reset!
      request(Net::HTTP::Post, "/reset")
      @toxics.clear
      return if request(Net::HTTP::Get, "/proxies/#{NAME}", allow: [404]).code == "200"
      request(Net::HTTP::Post, "/proxies", {name: NAME, listen: "0.0.0.0:29092", upstream: "kafka:19092", enabled: true})
    end

    # type: latency (latency, jitter ms), bandwidth (rate KB/s), slicer, slow_close (delay ms), timeout (timeout ms,
    # 0 = hold the data until the toxic is removed), reset_peer (timeout ms), limit_data (bytes).
    # stream: :upstream (client to broker) or :downstream (broker to client); toxicity is the chance per connection.
    def add(name, type, stream: :downstream, toxicity: 1.0, **attributes)
      request(Net::HTTP::Post, "/proxies/#{NAME}/toxics",
        {name: name, type: type.to_s, stream: stream.to_s, toxicity: toxicity, attributes: attributes})
      @toxics << name
    end

    # The same toxic on both directions: names get an _up and a _down suffix.
    def add_both(name, type, **attributes)
      add("#{name}_up", type, stream: :upstream, **attributes)
      add("#{name}_down", type, stream: :downstream, **attributes)
    end

    def remove(name)
      request(Net::HTTP::Delete, "/proxies/#{NAME}/toxics/#{name}")
      @toxics.delete(name)
    end

    def remove_both(name)
      remove("#{name}_up")
      remove("#{name}_down")
    end

    def clear_toxics = @toxics.dup.each {|name| remove(name)}

    # Disabled: open connections are closed and Toxiproxy stops listening, so a dial gets ECONNREFUSED.
    def enabled=(value)
      request(Net::HTTP::Post, "/proxies/#{NAME}", {enabled: value})
    end

    private

    def request(klass, path, body = nil, allow: [])
      http = Net::HTTP.new(NF_API.host, NF_API.port)
      http.open_timeout = http.read_timeout = 10
      req = klass.new(path)
      if body
        req["Content-Type"] = "application/json"
        req.body = JSON.generate(body)
      end
      response = http.request(req)
      raise "Toxiproxy #{klass::METHOD} #{path} #{body.inspect}: #{response.code} #{response.body}" unless response.is_a?(Net::HTTPSuccess) || allow.include?(response.code.to_i)
      response
    end
  end

  # Counts what the instrumentation reports: requests that failed (by error class), connections made and lost,
  # producer retries and rebalances. The clients call it from many fibers; Ruby's Hash updates need no lock here.
  class NfEvents
    attr_reader :request_errors, :retries, :rebalances, :connects, :disconnects, :connect_errors

    def initialize
      @request_errors = Hash.new(0)
      @retries = Hash.new(0)
      @rebalances = []
      @connects = 0
      @connect_errors = Hash.new(0)
      @disconnects = Hash.new(0)
    end

    def call(event, payload)
      case event.to_s
      when "request.async_kafka" then @request_errors[payload[:error]] += 1 if payload[:error]
      when "producer.retry.async_kafka" then @retries[payload[:reason]] += 1
      when "connection.connect.async_kafka"
        payload[:error] ? @connect_errors[payload[:error]] += 1 : @connects += 1
      when "connection.disconnect.async_kafka" then @disconnects[payload[:error] || "closed"] += 1
      when "consumer.rebalance.async_kafka" then @rebalances << [payload[:phase], payload[:reason]]
      end
    end

    def timeouts = @request_errors.sum {|klass, n| klass.to_s.include?("Timeout") || klass.to_s.include?("Deadline") ? n : 0}
    def lost_rebalances = @rebalances.count {|_, reason| reason == :lost}
    def real_rebalances = @rebalances.count {|phase, reason| phase == :assigned && reason != :initial}
  end

  def nf_summary(hash) = hash.empty? ? "none" : hash.sort_by {|_, n| -n}.map {|klass, n| "#{klass.to_s.split("::").last}=#{n}"}.join(", ")

  def nf_percentile(values, fraction)
    return 0.0 if values.empty?
    sorted = values.sort
    sorted[((sorted.size - 1) * fraction).ceil]
  end

  # Open IO objects and live fibers of this process, after a GC: the "no socket / fiber growth" measure.
  def nf_resources
    2.times {GC.start}
    {sockets: ObjectSpace.each_object(IO).count {|io| !io.closed? && io.is_a?(BasicSocket)},
     fibers: ObjectSpace.each_object(Fiber).count(&:alive?)}
  end

  # What a record looks like on the wire: its sequence number, then filler up to exactly `size` bytes, so a frame cut or
  # corrupted anywhere shows up as a payload that does not match.
  def nf_payload(seq, size)
    head = "#{seq}:"
    (head + ("%08x" % (seq * 2_654_435_761 % 2**32)) * ((size - head.size) / 8 + 1))[0, [size, head.size].max]
  end

  # The sequence number of a record, or nil when its payload is not what nf_payload makes of that number.
  def nf_seq(value, size)
    seq = value.to_s[/\A\d+/]&.to_i
    seq if seq && value.b == nf_payload(seq, size).b
  end

  def nf_topic(prefix)
    name = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"
    Sync do
      admin = NF::Admin.new(bootstrap_servers: NF_DIRECT)
      begin
        admin.create_topic(name, partitions: NF_PARTITIONS, replication_factor: 1)
      ensure
        admin.close
      end
    end
    name
  end

  # Every record of the topic read through the direct (unfaulted) listener: [partition, offset, value].
  def nf_read_all(topic)
    Sync do
      consumer = NF::Consumer.new(bootstrap_servers: NF_DIRECT, auto_offset_reset: :earliest)
      begin
        tps = NF_PARTITIONS.times.map {|p| NF::TopicPartition[topic, p]}
        consumer.assign(tps)
        ends = consumer.end_offsets(tps)
        records = []
        deadline = nf_clock + 60
        until tps.all? {|tp| consumer.position(tp) >= ends[tp]}
          raise "read-back timed out" if nf_clock > deadline
          consumer.poll(timeout: 0.5).each {|r| records << [r.partition, r.offset, r.value]}
        end
        records
      ensure
        consumer.close
      end
    end
  end
end
