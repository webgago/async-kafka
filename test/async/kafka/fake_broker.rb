# frozen_string_literal: true

require "socket"
require "async"
require "async/kafka"

# A tiny in-process Kafka broker for unit tests: framing + the generated messages, with scriptable
# behaviours. A handler returns a response message, or one of the action structs below.
class FakeBroker
  Request = Struct.new(:api_key, :version, :correlation_id, :client_id, :message, :connection, keyword_init: true)

  # Delay with a nil response answers with the broker's default response after the pause.
  Delay = Struct.new(:seconds, :response)
  Truncate = Struct.new(:response)
  WrongCorrelation = Struct.new(:response, :correlation_id)
  Disconnect = Class.new
  GarbageBody = Class.new
  Oversize = Class.new
  Hang = Class.new

  Messages = Async::Kafka::Protocol::Messages
  Protocol = Async::Kafka::Protocol

  attr_reader :port, :requests, :max_pending, :connections_accepted

  # topics: {"name" => partition_count}; api_versions_max: highest ApiVersions version it understands.
  def initialize(node_id: 1, topics: {}, api_versions_max: 3, ranges: nil)
    @node_id = node_id
    @topics = topics
    @api_versions_max = api_versions_max
    @ranges = ranges || Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    @handlers = {}
    @requests = []
    @pending = 0
    @max_pending = 0
    @connections_accepted = 0
    @clients = []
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
  def serve(client)
    queue = Thread::Queue.new
    worker = Async::Task.current.async {process(client, queue)}
    loop do
      prefix = client.read(4) or break
      payload = client.read(prefix.unpack1("l>")) or break
      @pending += 1
      @max_pending = [@max_pending, @pending].max
      queue << payload
    end
  rescue IOError, SystemCallError
    nil
  ensure
    worker&.stop
    client.close unless client.closed?
  end

  def process(client, queue)
    loop do
      request = parse(queue.pop, client)
      @requests << request
      reply = handle(request)
      begin
        deliver(client, request, reply)
      ensure
        @pending -= 1
      end
    end
  rescue IOError, SystemCallError
    nil
  end

  def parse(payload, client)
    api_key = payload.byteslice(0, 2).unpack1("s>")
    version = payload.byteslice(2, 2).unpack1("s>")
    dec = Protocol::Decoder.new(payload)
    header = Protocol::RequestHeader.decode(dec, Protocol::RequestHeader.version_for(api_key, version))
    klass = Messages::REGISTRY.fetch(api_key)[:request]
    message = klass.decode(payload.byteslice(dec.pos..), version)
    Request.new(api_key: api_key, version: version, correlation_id: header.correlation_id,
      client_id: header.client_id, message: message, connection: client)
  end

  def handle(request)
    handler = @handlers[request.api_key]
    handler ? handler.call(request) : default_response(request)
  end

  def default_response(request)
    case request.api_key
    when 18 then api_versions(request)
    when 3 then metadata(request)
    else raise "FakeBroker has no handler for api_key #{request.api_key}"
    end
  end

  def deliver(client, request, reply)
    case reply
    when Disconnect then client.close
    when Hang then sleep
    when GarbageBody
      header = Protocol::ResponseHeader.new(correlation_id: request.correlation_id)
      client.write(Protocol::Framing.frame(header.encode(Protocol::ResponseHeader.version_for(3, request.version)) + "\xff\xff\xff".b))
    when Oversize then client.write([0x7fff_fff0].pack("l>") + "xxxx")
    when V0Reply then client.write(frame_for(request, reply.response, version: 0))
    when Delay
      sleep reply.seconds
      deliver(client, request, reply.response || default_response(request))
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
    wanted = request.message.topics&.map(&:name) || @topics.keys
    topics = wanted.map do |name|
      count = @topics[name]
      if count.nil?
        Messages::MetadataResponse::MetadataResponseTopic.new(error_code: 3, name: name, partitions: [])
      else
        partitions = Array.new(count) do |i|
          Messages::MetadataResponse::MetadataResponsePartition.new(partition_index: i, leader_id: @node_id,
            leader_epoch: 0, replica_nodes: [@node_id], isr_nodes: [@node_id])
        end
        Messages::MetadataResponse::MetadataResponseTopic.new(name: name, topic_id: ("\x01" * 16).b,
          partitions: partitions)
      end
    end
    broker = Messages::MetadataResponse::MetadataResponseBroker.new(node_id: @node_id, host: "127.0.0.1", port: @port)
    Messages::MetadataResponse.new(brokers: [broker], cluster_id: "fake", controller_id: @node_id, topics: topics)
  end
end
