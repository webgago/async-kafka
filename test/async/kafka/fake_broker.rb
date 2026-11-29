# frozen_string_literal: true

require "socket"
require "openssl"
require "async"
require "async/kafka"
require_relative "fake_logs"
require_relative "fake_sasl"

# A tiny in-process Kafka broker for unit tests: framing + the generated messages, with scriptable
# behaviours. A handler returns a response message, or one of the action structs below.
class FakeBroker
  # `arrived_pending` is how many requests of the connection were unanswered when this one arrived (itself included).
  Request = Struct.new(:api_key, :version, :correlation_id, :client_id, :message, :connection, :arrived_pending,
    :received_at, keyword_init: true)

  # Delay with a nil response answers with the broker's default response after the pause.
  Delay = Struct.new(:seconds, :response)
  Truncate = Struct.new(:response)
  WrongCorrelation = Struct.new(:response, :correlation_id)
  Disconnect = Class.new
  GarbageBody = Class.new
  Oversize = Class.new
  Hang = Class.new
  NoReply = Class.new
  # Produce hook results: reject partitions with error codes ({[topic, partition] => code}, others are appended
  # normally); or append everything and then drop the connection without answering (an ambiguous failure).
  Fail = Struct.new(:codes)
  ApplyThenDisconnect = Class.new
  # Fetch hook results: per-partition error codes ({[topic, partition] => code}) and/or bytes to cut off the end of
  # a partition's records ({[topic, partition] => count or ->(part, size) {count}}, a truncated trailing batch).
  FetchFault = Struct.new(:codes, :cut, keyword_init: true)
  # What the broker received in one Fetch / ListOffsets request.
  FetchCall = Struct.new(:request, :broker, :partitions, :at, keyword_init: true)
  FetchPart = Struct.new(:topic, :partition, :offset, :max_bytes, :epoch)
  # What the broker received in one Produce request, with the batches decoded by the project's own codec.
  ProduceCall = Struct.new(:request, :broker, :partitions, keyword_init: true)
  PartitionCall = Struct.new(:topic, :partition, :bytes, :batches, keyword_init: true)
  # One record as stored in a partition log.
  Stored = Struct.new(:offset, :key, :value, :headers, :timestamp, :producer_id, :producer_epoch, :base_sequence,
    keyword_init: true)

  # State shared by the brokers of one fake cluster: who leads which partition, the partition logs (with a
  # broker-like idempotence check) and producer ids.
  class Directory
    attr_reader :brokers, :topics, :logs, :batches, :init_requests, :fetch_logs, :internal_topics, :topic_configs

    # topics: {"name" => partition_count | [leader_node_id, ...]} (-1 = no leader). Counts are led by the
    # first broker that joins.
    def initialize(topics, strict_first_sequence: true)
      @strict_first_sequence = strict_first_sequence
      @topics = topics.transform_values {|v| v.is_a?(Integer) ? v : v.dup}
      @brokers = []
      @logs = Hash.new {|h, k| h[k] = []}
      @batches = Hash.new {|h, k| h[k] = []}
      @producers = {}
      @next_pid = 1000
      @init_requests = []
      @fetch_logs = Hash.new {|h, k| h[k] = FakeLog.new}
      @internal_topics = []
      @topic_configs = {}
    end

    # The log Fetch and ListOffsets serve for a partition (see FakeLog).
    def log(topic, partition) = @fetch_logs[[topic, partition]]

    # Hands leadership to another broker and bumps the leader epoch.
    def move_leader(topic, partition, node_id)
      @topics[topic][partition] = node_id
      log(topic, partition).leader_epoch += 1
    end

    def add(broker)
      @brokers << broker
      @topics.transform_values! {|v| v.is_a?(Integer) ? Array.new(v) {broker.node_id} : v}
    end

    def broker(node_id) = @brokers.find {|b| b.node_id == node_id}
    def leader(topic, partition) = @topics.dig(topic, partition)
    def new_producer_id = (@next_pid += 1)
    def records(topic, partition) = @logs[[topic, partition]]

    # Appends the decoded batches like a broker would. Returns [error_code, base_offset].
    def append(topic, partition, batches)
      log = @logs[[topic, partition]]
      base = log.size
      batches.each do |batch|
        if batch.producer_id >= 0
          state = (@producers[[topic, partition, batch.producer_id]] ||= {next: @strict_first_sequence ? 0 : batch.base_sequence, seen: {}})
          if batch.base_sequence != state[:next]
            return [46, state[:seen][batch.base_sequence]] if state[:seen].key?(batch.base_sequence)
            return [45, -1]
          end
          state[:seen][batch.base_sequence] = log.size
          state[:next] = (batch.base_sequence + batch.records.size) % 2**31
        end
        @batches[[topic, partition]] << batch
        batch.records.each do |r|
          log << Stored.new(offset: log.size, key: r.key, value: r.value, headers: r.headers, timestamp: r.timestamp,
            producer_id: batch.producer_id, producer_epoch: batch.producer_epoch, base_sequence: batch.base_sequence)
        end
      end
      [0, base]
    end
  end

  Messages = Async::Kafka::Protocol::Messages
  Protocol = Async::Kafka::Protocol

  attr_reader :port, :requests, :max_pending, :connections_accepted, :node_id, :directory, :produce_calls,
    :fetch_calls, :list_offsets_calls, :sasl, :tls_failures, :tls_handshakes
  attr_accessor :tls
  attr_accessor :produce_hook, :fetch_hook, :throttle_ms

  # topics: {"name" => partition_count}; api_versions_max: highest ApiVersions version it understands.
  # tls: a server-side OpenSSL::SSL::SSLContext (the listener speaks TLS); sasl: a FakeSasl (the listener demands
  # SASL authentication before any request but ApiVersions); max_frame: requests larger than this close the
  # connection, as a real broker's socket.request.max.bytes does.
  def initialize(node_id: 1, topics: {}, api_versions_max: 3, ranges: nil, directory: nil, tls: nil, sasl: nil,
    max_frame: 100 * 1024 * 1024)
    @node_id = node_id
    @directory = directory || Directory.new(topics)
    @directory.add(self)
    @produce_calls = []
    @fetch_calls = []
    @list_offsets_calls = []
    @api_versions_max = api_versions_max
    @ranges = ranges || Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    @handlers = {}
    @requests = []
    @pending = 0
    @max_pending = 0
    @connections_accepted = 0
    @clients = []
    @tls = tls
    @sasl = sasl
    @max_frame = max_frame
    @connection_pending = Hash.new(0)
    @tls_failures = []
    @tls_handshakes = []
  end

  # Runs the block inside a reactor with a started broker; always stops the broker.
  def self.run(**options)
    Sync do |task|
      broker = new(**options).start(task)
      begin
        yield broker, task
      ensure
        broker.stop
      end
    end
  end

  def address = "127.0.0.1:#{@port}"

  # Client connections the broker still sees open.
  def open_connections = @clients.count {|c| !c.closed?}

  def on(api_key, &handler)
    @handlers[api_key] = handler
    self
  end

  def requests_for(api_key) = @requests.select {|r| r.api_key == api_key}

  def start(parent)
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.addr[1]
    @accepter = parent.async(transient: true) do
      loop do
        client = @server.accept
        @connections_accepted += 1
        @clients << client
        parent.async(transient: true) {serve(client)}
      end
    rescue IOError, SystemCallError
      nil
    end
    self
  end

  def stop
    @accepter&.stop
    @server&.close
    @clients.each {|c| c.close unless c.closed?}
  end

  private

  # Requests are read eagerly (so pipelining is visible in max_pending) and answered in order.
  def serve(raw)
    client = wrap_tls(raw) or return
    queue = Thread::Queue.new
    worker = Async::Task.current.async {process(client, queue)}
    loop do
      prefix = client.read(4) or break
      length = prefix.unpack1("l>")
      break if length.negative? || length > @max_frame
      payload = client.read(length) or break
      @pending += 1
      @max_pending = [@max_pending, @pending].max
      @connection_pending[client] += 1
      queue << [payload, @connection_pending[client]]
    end
  rescue IOError, SystemCallError, OpenSSL::SSL::SSLError
    nil
  ensure
    worker&.stop
    @sasl&.forget(client) if client
    @connection_pending.delete(client)
    client.close if client && !client.closed?
    raw.close unless raw.closed?
  end

  # nil (and the socket closed) when the handshake fails.
  def wrap_tls(raw)
    return raw unless @tls
    ssl = OpenSSL::SSL::SSLSocket.new(raw, @tls)
    ssl.sync = true
    ssl.sync_close = true
    ssl.accept
    @tls_handshakes << {version: ssl.ssl_version, peer_cert: ssl.peer_cert}
    ssl
  rescue OpenSSL::SSL::SSLError, IOError, SystemCallError => e
    @tls_failures << e.message
    raw.close unless raw.closed?
    nil
  end

  def process(client, queue)
    loop do
      payload, arrived = queue.pop
      request = parse(payload, client, arrived)
      @requests << request
      reply = handle(request)
      begin
        deliver(client, request, reply)
      ensure
        @pending -= 1
        @connection_pending[client] -= 1
      end
    end
  rescue IOError, SystemCallError, OpenSSL::SSL::SSLError
    nil
  end

  def parse(payload, client, arrived = 1)
    api_key = payload.byteslice(0, 2).unpack1("s>")
    version = payload.byteslice(2, 2).unpack1("s>")
    dec = Protocol::Decoder.new(payload)
    header = Protocol::RequestHeader.decode(dec, Protocol::RequestHeader.version_for(api_key, version))
    klass = Messages::REGISTRY.fetch(api_key)[:request]
    message = klass.decode(payload.byteslice(dec.pos..), version)
    Request.new(api_key: api_key, version: version, correlation_id: header.correlation_id,
      client_id: header.client_id, message: message, connection: client, arrived_pending: arrived,
      received_at: Process.clock_gettime(Process::CLOCK_MONOTONIC))
  end

  def handle(request)
    if @sasl && (reply = @sasl.intercept(request, disconnect: Disconnect))
      return reply
    end
    handler = @handlers[request.api_key]
    handler ? handler.call(request) : default_response(request)
  end

  def default_response(request, hook: true)
    case request.api_key
    when 18 then api_versions(request)
    when 3 then metadata(request)
    when 0 then produce(request, hook: hook)
    when 1 then fetch(request, hook: hook)
    when 2 then list_offsets(request)
    when 22 then init_producer_id(request)
    when 19 then create_topics(request)
    when 20 then delete_topics(request)
    when 17, 36 then raise "SASL request without a FakeSasl on the broker"
    else raise "FakeBroker has no handler for api_key #{request.api_key}"
    end
  end

  def deliver(client, request, reply)
    case reply
    when Disconnect then client.close
    when Hang then sleep
    when NoReply then nil
    when GarbageBody
      header = Protocol::ResponseHeader.new(correlation_id: request.correlation_id)
      client.write(Protocol::Framing.frame(header.encode(Protocol::ResponseHeader.version_for(request.api_key, request.version)) + "\xff\xff\xff".b))
    when Oversize then client.write([0x7fff_fff0].pack("l>") + "xxxx")
    when V0Reply then client.write(frame_for(request, reply.response, version: 0))
    when Delay
      sleep reply.seconds
      deliver(client, request, reply.response || default_response(request, hook: false))
    when Truncate
      frame = frame_for(request, reply.response)
      client.write(frame.byteslice(0, frame.bytesize / 2))
      client.close
    when WrongCorrelation
      client.write(frame_for(request, reply.response, correlation_id: reply.correlation_id))
    else
      client.write(frame_for(request, reply))
    end
  end

  # `version:` lets a reply use a different body version than the request (KIP-511 ApiVersions fallback).
  def frame_for(request, response, correlation_id: request.correlation_id, version: request.version)
    header_version = Protocol::ResponseHeader.version_for(request.api_key, version)
    header = Protocol::ResponseHeader.new(correlation_id: correlation_id)
    Protocol::Framing.frame(header.encode(header_version) + response.encode(version))
  end

  def api_versions(request)
    entries = @ranges.map do |key, range|
      max = key == 18 ? [range.end, @api_versions_max].min : range.end
      Messages::ApiVersionsResponse::ApiVersion.new(api_key: key, min_version: range.begin, max_version: max)
    end
    if request.version > @api_versions_max
      # KIP-511: an unsupported ApiVersions version is answered with error 35 in a v0-encoded response.
      response = Messages::ApiVersionsResponse.new(error_code: 35, api_keys: entries.select {|e| e.api_key == 18})
      V0Reply.new(response)
    else
      Messages::ApiVersionsResponse.new(error_code: 0, api_keys: entries)
    end
  end

  V0Reply = Struct.new(:response)

  def metadata(request)
    wanted = request.message.topics&.map(&:name) || @directory.topics.keys
    topics = wanted.map do |name|
      leaders = @directory.topics[name]
      if leaders.nil?
        Messages::MetadataResponse::MetadataResponseTopic.new(error_code: 3, name: name, partitions: [])
      else
        partitions = leaders.each_with_index.map do |leader, i|
          Messages::MetadataResponse::MetadataResponsePartition.new(partition_index: i, leader_id: leader,
            error_code: leader.negative? ? 5 : 0, leader_epoch: @directory.log(name, i).leader_epoch, replica_nodes: [leader], isr_nodes: [leader])
        end
        Messages::MetadataResponse::MetadataResponseTopic.new(name: name, topic_id: ("\x01" * 16).b,
          is_internal: @directory.internal_topics.include?(name), partitions: partitions)
      end
    end
    brokers = @directory.brokers.map do |b|
      Messages::MetadataResponse::MetadataResponseBroker.new(node_id: b.node_id, host: "127.0.0.1", port: b.port)
    end
    Messages::MetadataResponse.new(brokers: brokers, cluster_id: "fake", controller_id: @node_id, topics: topics)
  end

  # Creates topics led by this broker (a topic that exists answers TOPIC_ALREADY_EXISTS, a bad count or replication
  # factor the broker's own codes) and remembers the requested configs in directory.topic_configs.
  def create_topics(request)
    results = request.message.topics.map do |topic|
      code = if @directory.topics.key?(topic.name) then 36
      elsif topic.num_partitions < 1 then 37
      elsif topic.replication_factor < 1 || topic.replication_factor > @directory.brokers.size then 38
      else 0
      end
      if code.zero?
        @directory.topics[topic.name] = Array.new(topic.num_partitions) {@node_id}
        @directory.topic_configs[topic.name] = topic.configs.to_h {|c| [c.name, c.value]}
      end
      Messages::CreateTopicsResponse::CreatableTopicResult.new(name: topic.name, error_code: code,
        error_message: (code.zero? ? nil : "fake broker says no"), num_partitions: topic.num_partitions,
        replication_factor: topic.replication_factor)
    end
    Messages::CreateTopicsResponse.new(topics: results)
  end

  def delete_topics(request)
    message = request.message
    names = message.topics.empty? ? message.topic_names : message.topics.map(&:name)
    results = names.map do |name|
      code = @directory.topics.delete(name) ? 0 : 3
      Messages::DeleteTopicsResponse::DeletableTopicResult.new(name: name, error_code: code)
    end
    Messages::DeleteTopicsResponse.new(responses: results)
  end

  def init_producer_id(request)
    @directory.init_requests << request
    Messages::InitProducerIdResponse.new(producer_id: @directory.new_producer_id, producer_epoch: 0)
  end

  def produce(request, hook:)
    message = request.message
    partitions = message.topic_data.flat_map do |topic|
      topic.partition_data.map do |part|
        PartitionCall.new(topic: topic.name, partition: part.index, bytes: part.records,
          batches: Async::Kafka::RecordBatch.decode_all(part.records)[:batches])
      end
    end
    call = ProduceCall.new(request: request, broker: self, partitions: partitions)
    @produce_calls << call if hook
    action = hook && @produce_hook&.call(call)
    return action if action && !action.is_a?(Fail) && !action.is_a?(ApplyThenDisconnect)

    codes = action.is_a?(Fail) ? action.codes : {}
    results = partitions.group_by(&:topic).map do |name, parts|
      responses = parts.map do |pc|
        code = codes[[pc.topic, pc.partition]]
        code ||= (@directory.leader(pc.topic, pc.partition) == @node_id ? nil : 6)
        base = -1
        unless code
          code, base = @directory.append(pc.topic, pc.partition, pc.batches)
          base ||= -1
        end
        Messages::ProduceResponse::PartitionProduceResponse.new(index: pc.partition, error_code: code, base_offset: base)
      end
      Messages::ProduceResponse::TopicProduceResponse.new(name: name, partition_responses: responses)
    end
    return Disconnect.new if action.is_a?(ApplyThenDisconnect)
    return NoReply.new if message.acks.zero?
    Messages::ProduceResponse.new(responses: results, throttle_time_ms: @throttle_ms || 0)
  end
  def fetch(request, hook:)
    message = request.message
    parts = message.topics.flat_map do |topic|
      topic.partitions.map do |p|
        FetchPart.new(topic.topic, p.partition, p.fetch_offset, p.partition_max_bytes, p.current_leader_epoch)
      end
    end
    call = FetchCall.new(request: request, broker: self, partitions: parts, at: Process.clock_gettime(Process::CLOCK_MONOTONIC))
    @fetch_calls << call if hook
    action = hook ? @fetch_hook&.call(call) : nil
    return action if action && !action.is_a?(FetchFault)

    deadline = call.at + message.max_wait_ms / 1000.0
    loop do
      response, bytes, errors = build_fetch_response(message, parts, action.is_a?(FetchFault) ? action : nil)
      done = errors || bytes >= [message.min_bytes, 1].max || message.max_wait_ms.zero? ||
        Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
      return response if done
      sleep 0.005
    end
  end

  # [response, bytes of records, whether any partition carries an error]
  def build_fetch_response(message, parts, fault)
    read_committed = message.isolation_level == 1
    total = 0
    errors = false
    topics = parts.group_by(&:topic).map do |name, group|
      partitions = group.map do |part|
        tp = [part.topic, part.partition]
        leader = @directory.leader(*tp)
        log = @directory.log(*tp)
        code = fault&.codes&.[](tp)
        code ||= if leader.nil? then 3
        elsif leader != @node_id then 6
        elsif part.epoch >= 0 && part.epoch < log.leader_epoch then 74
        elsif part.epoch > log.leader_epoch then 75
        end
        bytes = "".b
        aborted = []
        unless code
          code, bytes, aborted = log.read(part.offset, part.max_bytes, read_committed: read_committed)
          cut = fault&.cut&.[](tp)
          cut = cut.call(part, bytes.bytesize) if cut.respond_to?(:call)
          bytes = bytes.byteslice(0, bytes.bytesize - cut) if cut&.positive?
        end
        errors ||= code != 0
        total += bytes.bytesize
        Messages::FetchResponse::PartitionData.new(partition_index: part.partition, error_code: code,
          high_watermark: log.high_watermark, last_stable_offset: log.last_stable_offset,
          log_start_offset: log.start_offset, records: bytes,
          aborted_transactions: aborted.map {|a| Messages::FetchResponse::AbortedTransaction.new(producer_id: a.producer_id, first_offset: a.first_offset)})
      end
      Messages::FetchResponse::FetchableTopicResponse.new(topic: name, partitions: partitions)
    end
    [Messages::FetchResponse.new(responses: topics), total, errors]
  end

  def list_offsets(request)
    message = request.message
    @list_offsets_calls << request
    read_committed = message.isolation_level == 1
    topics = message.topics.map do |topic|
      partitions = topic.partitions.map do |p|
        log = @directory.log(topic.name, p.partition_index)
        leader = @directory.leader(topic.name, p.partition_index)
        offset = -1
        timestamp = -1
        code = if leader.nil? then 3
        elsif leader != @node_id then 6
        else 0
        end
        if code.zero?
          case p.timestamp
          when -2 then offset = log.start_offset
          when -1 then offset = read_committed ? log.last_stable_offset : log.high_watermark
          else
            found = log.offset_for_time(p.timestamp)
            offset, timestamp = found if found
          end
        end
        Messages::ListOffsetsResponse::ListOffsetsPartitionResponse.new(partition_index: p.partition_index,
          error_code: code, timestamp: timestamp, offset: offset, leader_epoch: log.leader_epoch)
      end
      Messages::ListOffsetsResponse::ListOffsetsTopicResponse.new(name: topic.name, partitions: partitions)
    end
    Messages::ListOffsetsResponse.new(topics: topics)
  end
end
