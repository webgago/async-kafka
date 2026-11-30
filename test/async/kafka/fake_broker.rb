# frozen_string_literal: true

require "socket"
require "digest"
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
  # `partitions` are the ones the request carried (all of them, or only the changed ones in a fetch session),
  # `forgotten` the [topic name or id, partition] pairs it dropped from its session.
  FetchCall = Struct.new(:request, :broker, :partitions, :forgotten, :at, keyword_init: true)
  # A fetch session of the fake broker: `parts` {[topic or id, partition] => FetchPart}, `reported` the marks last answered.
  FetchSessionState = Struct.new(:epoch, :parts, :reported, keyword_init: true)
  # `topic_id` is the id a v13+ request named (the broker maps it to `topic`; nil `topic`: the id is not hosted here).
  FetchPart = Struct.new(:topic, :partition, :offset, :max_bytes, :epoch, :last_epoch, :topic_id)
  # What the broker received in one Produce request, with the batches decoded by the project's own codec.
  ProduceCall = Struct.new(:request, :broker, :partitions, keyword_init: true)
  PartitionCall = Struct.new(:topic, :partition, :bytes, :batches, keyword_init: true)
  # One record as stored in a partition log.
  Stored = Struct.new(:offset, :key, :value, :headers, :timestamp, :producer_id, :producer_epoch, :base_sequence,
    :txn_id, :txn_number, keyword_init: true)

  # What the fake transaction coordinator knows of one transactional id: its producer id and epoch, the partitions and
  # group offsets of the open transaction, and `number`, which counts the transactions it ended (a record remembers the
  # number of the transaction it was written in, see Directory#visible?). `state` is :empty or :ongoing.
  FakeTxn = Struct.new(:id, :producer_id, :epoch, :state, :partitions, :groups, :pending_offsets, :number, :timeout_ms,
    keyword_init: true)

  # A consumer group the fake brokers know (Admin tests): `coordinator` is the node id that coordinates it (nil: the first
  # broker), `members` are FakeMember entries (metadata and assignment are the raw consumer-protocol bytes).
  # `offsets` is {[topic, partition] => offset} committed for the group (OffsetCommit / OffsetFetch / OffsetDelete).
  FakeGroup = Struct.new(:id, :coordinator, :state, :protocol_type, :protocol, :members, :offsets, keyword_init: true)
  FakeMember = Struct.new(:member_id, :group_instance_id, :client_id, :client_host, :metadata, :assignment,
    keyword_init: true)

  # State shared by the brokers of one fake cluster: who leads which partition, the partition logs (with a
  # broker-like idempotence check) and producer ids.
  class Directory
    attr_reader :brokers, :topics, :logs, :batches, :init_requests, :fetch_logs, :internal_topics, :topic_configs,
      :groups, :broker_configs, :transactions, :outcomes, :txn_requests, :acls, :left_members
    # The node id of the transaction coordinator (nil: the first broker).
    attr_accessor :txn_coordinator

    # topics: {"name" => partition_count | [leader_node_id, ...]} (-1 = no leader). Counts are led by the
    # first broker that joins.
    # bump_epochs: answer InitProducerId v3+ that carries a producer id and epoch like KIP-360 says (same id, epoch
    # + 1) instead of like Kafka 4.0 does for a producer without a transactional id (a new id, epoch 0).
    def initialize(topics, strict_first_sequence: true, bump_epochs: false)
      @strict_first_sequence = strict_first_sequence
      @bump_epochs = bump_epochs
      @topics = topics.transform_values {|v| v.is_a?(Integer) ? v : v.dup}
      @topic_ids = {}
      @id_generation = 0
      @brokers = []
      @replicas = {}
      @preferred_replicas = {}
      @logs = Hash.new {|h, k| h[k] = []}
      @batches = Hash.new {|h, k| h[k] = []}
      @producers = {}
      @epochs = {}
      @next_pid = 1000
      @init_requests = []
      @fetch_logs = Hash.new {|h, k| h[k] = FakeLog.new}
      @internal_topics = []
      @topic_configs = {}
      @groups = {}
      @broker_configs = Hash.new {|h, k| h[k] = {}}
      @transactions = {}
      @outcomes = {} # [transactional id, transaction number] => :commit or :abort
      @acls = [] # AclCreation-like entries (see FakeBroker#create_acls), in creation order
      @left_members = [] # [group id, member id, group instance id] of every member LeaveGroup removed
      @txn_requests = [] # [api_key, message] of AddPartitionsToTxn, AddOffsetsToTxn, TxnOffsetCommit and EndTxn, in order
    end

    def txn_coordinator_node = @txn_coordinator || @brokers.first.node_id

    # The transaction state of `id` (created by the first InitProducerId).
    def transaction(id) = @transactions[id]

    # Is the record visible to a read_committed consumer: not transactional, or written by a transaction that committed.
    def visible?(stored) = stored.txn_id.nil? || @outcomes[[stored.txn_id, stored.txn_number]] == :commit

    # The records of the partition a read_committed (`committed: true`) or read_uncommitted consumer would see.
    def visible_records(topic, partition, committed: true)
      committed ? records(topic, partition).select {|r| visible?(r)} : records(topic, partition).dup
    end

    # InitProducerId of a transactional id: a new id starts at epoch 0; a known one gets its epoch bumped (fencing the older
    # producer; the transaction it left open is aborted). A request that names a producer id and epoch (KIP-360) must name
    # the current ones. Returns [error_code, producer_id, epoch].
    def init_transactional(id, producer_id, epoch, timeout_ms)
      txn = @transactions[id]
      if txn.nil?
        txn = @transactions[id] = FakeTxn.new(id: id, producer_id: new_producer_id, epoch: -1, state: :empty,
          partitions: [], groups: [], pending_offsets: {}, number: 0, timeout_ms: timeout_ms)
      elsif producer_id >= 0 && (producer_id != txn.producer_id || epoch != txn.epoch)
        return [epoch < txn.epoch ? 47 : 49, -1, -1]
      end
      finish_txn(txn, :abort) if txn.state == :ongoing
      txn.epoch += 1
      txn.timeout_ms = timeout_ms
      [0, txn.producer_id, txn.epoch]
    end

    # Applies the outcome of the open transaction: its records become visible (commit) or not (abort), and the offsets it
    # sent become the group's committed offsets (commit).
    def finish_txn(txn, outcome)
      @outcomes[[txn.id, txn.number]] = outcome
      if outcome == :commit
        txn.pending_offsets.each do |group_id, offsets|
          group = @groups[group_id] || add_group(group_id, state: "Empty")
          group.offsets.merge!(offsets)
        end
      end
      txn.partitions = []
      txn.groups = []
      txn.pending_offsets = {}
      txn.state = :empty
      txn.number += 1
    end

    # Groups on the KIP-848 protocol: {id => Messages::ConsumerGroupDescribeResponse::DescribedGroup}. Like Kafka 4.0, the
    # brokers answer ConsumerGroupDescribe for them and DescribeGroups reports them Dead.
    def consumer_groups = (@consumer_groups ||= {})

    # Registers a consumer group for the Admin group calls.
    def add_group(id, coordinator: nil, state: "Stable", protocol_type: "consumer", protocol: "range", members: [], offsets: {})
      @groups[id] = FakeGroup.new(id: id, coordinator: coordinator, state: state, protocol_type: protocol_type,
        protocol: protocol, members: members, offsets: offsets.dup)
    end

    def coordinator_of(group_id) = @groups[group_id]&.coordinator || @brokers.first.node_id

    # The topic id Metadata reports (KIP-516): stable per topic until `recreate_topic`.
    def topic_id(name) = @topic_ids[name] ||= Digest::MD5.digest(name)

    # The topic that has this id now (nil: no such topic, as after a delete or re-create).
    def topic_name(id) = @topics.keys.find {|name| topic_id(name) == id}

    # Deletes the topic and creates it again with the same leaders: a new topic id, empty logs, leader epochs from 0.
    def recreate_topic(name)
      @id_generation += 1
      @topic_ids[name] = Digest::MD5.digest("#{name}##{@id_generation}")
      @topics.fetch(name).each_index do |i|
        @fetch_logs.delete([name, i])
        @logs.delete([name, i])
        @batches.delete([name, i])
      end
    end

    # The log Fetch and ListOffsets serve for a partition (see FakeLog).
    def log(topic, partition) = @fetch_logs[[topic, partition]]

    # Follower fetching (KIP-392): `node_id` may serve Fetch requests for the partition from the shared log.
    def add_replica(topic, partition, node_id)
      list = (@replicas[[topic, partition]] ||= [])
      list << node_id unless list.include?(node_id)
    end

    def replica?(topic, partition, node_id) = @replicas[[topic, partition]]&.include?(node_id) || false

    # The leader names `node_id` as preferred_read_replica to Fetch requests that carry a rack_id (nil: none).
    def prefer_replica(topic, partition, node_id)
      node_id ? add_replica(topic, partition, node_id) : nil
      @preferred_replicas[[topic, partition]] = node_id
    end

    def preferred_replica(topic, partition) = @preferred_replicas[[topic, partition]]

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
    def bump_epochs? = @bump_epochs
    def records(topic, partition) = @logs[[topic, partition]]

    # Appends the decoded batches like a broker would. Returns [error_code, base_offset].
    def append(topic, partition, batches)
      log = @logs[[topic, partition]]
      base = log.size
      batches.each do |batch|
        if batch.producer_id >= 0
          # Sequence state is per producer id and epoch: a higher epoch starts again at 0, a lower one is fenced.
          newest = (@epochs[batch.producer_id] ||= batch.producer_epoch)
          return [47, -1] if batch.producer_epoch < newest
          @epochs[batch.producer_id] = batch.producer_epoch
          state = (@producers[[topic, partition, batch.producer_id, batch.producer_epoch]] ||= {next: @strict_first_sequence ? 0 : batch.base_sequence, seen: {}})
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
    :fetch_calls, :list_offsets_calls, :epoch_calls, :sasl, :tls_failures, :tls_handshakes
  attr_accessor :tls
  # Fetch sessions (KIP-227): the sessions by id; `fetch_session_slots` caps how many exist (nil: unlimited; at the cap a
  # request that asks for a session gets none, like a broker with a full cache); `fetch_session_fault` is an error code
  # answered once to the next incremental request.
  attr_reader :fetch_sessions
  attr_accessor :fetch_session_slots, :fetch_session_fault
  # leader_hints: answer NOT_LEADER_OR_FOLLOWER to Produce (and, in Fetch, NOT_LEADER_OR_FOLLOWER / FENCED_LEADER_EPOCH) with the new leader and its epoch (KIP-951);
  # hint_endpoints: the node ids whose endpoints go into the answer's node_endpoints (default: none).
  attr_accessor :produce_hook, :fetch_hook, :throttle_ms, :leader_hints, :hint_endpoints

  # topics: {"name" => partition_count}; api_versions_max: highest ApiVersions version it understands.
  # tls: a server-side OpenSSL::SSL::SSLContext (the listener speaks TLS); sasl: a FakeSasl (the listener demands
  # SASL authentication before any request but ApiVersions); max_frame: requests larger than this close the
  # connection, as a real broker's socket.request.max.bytes does.
  # transaction_version: the finalized `transaction.version` the broker reports in ApiVersions v3+ (nil: it reports no
  # features, like a broker before 3.3); 2 makes its transaction coordinator behave as transaction protocol v2
  # (KIP-890 part 2) for the clients that speak it: Produce v12 and TxnOffsetCommit v5 add the partition / group
  # themselves and EndTxn v5 bumps the epoch and answers with the new producer id and epoch.
  def initialize(node_id: 1, topics: {}, api_versions_max: 3, ranges: nil, directory: nil, tls: nil, sasl: nil,
    max_frame: 100 * 1024 * 1024, transaction_version: nil)
    @transaction_version = transaction_version
    @node_id = node_id
    @directory = directory || Directory.new(topics)
    @directory.add(self)
    @produce_calls = []
    @fetch_calls = []
    @fetch_sessions = {}
    @next_session_id = 100
    @list_offsets_calls = []
    @epoch_calls = []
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
    when 23 then offset_for_leader_epoch(request)
    when 22 then init_producer_id(request)
    when 24, 25, 26, 28 then transaction_request(request)
    when 19 then create_topics(request)
    when 20 then delete_topics(request)
    when 10 then find_coordinator(request)
    when 15 then describe_groups(request)
    when 16 then list_groups(request)
    when 69 then consumer_group_describe(request)
    when 42 then delete_groups(request)
    when 8 then offset_commit(request)
    when 9 then offset_fetch(request)
    when 47 then offset_delete(request)
    when 32 then describe_configs(request)
    when 37 then create_partitions(request)
    when 44 then incremental_alter_configs(request)
    when 60 then describe_cluster(request)
    when 29 then describe_acls(request)
    when 30 then create_acls(request)
    when 31 then delete_acls(request)
    when 21 then delete_records(request)
    when 13 then leave_group(request)
    when 17, 36 then raise "SASL request without a FakeSasl on the broker"
    else raise "FakeBroker has no handler for api_key #{request.api_key}"
    end
  end

  # Ends the connection from the worker fiber while the reader fiber of `serve` is blocked reading the same socket.
  # Closing it here does not reliably reach the client on Ruby 4.0 (IO#close waits for, and interrupts, the other
  # fiber's blocked read), so shut the socket down instead: the client sees EOF at once, the blocked read returns nil,
  # and `serve` closes the socket in its ensure.
  def hang_up(client)
    io = client.respond_to?(:to_io) ? client.to_io : client
    io.shutdown(Socket::SHUT_RDWR)
  rescue IOError, SystemCallError
    nil
  end

  def deliver(client, request, reply)
    case reply
    when Disconnect then hang_up(client)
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
      hang_up(client)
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
      features = @transaction_version ? [Messages::ApiVersionsResponse::FinalizedFeatureKey.new(name: "transaction.version",
        max_version_level: @transaction_version, min_version_level: @transaction_version)] : []
      Messages::ApiVersionsResponse.new(error_code: 0, api_keys: entries, finalized_features: features,
        finalized_features_epoch: features.empty? ? -1 : 1)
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
        Messages::MetadataResponse::MetadataResponseTopic.new(name: name, topic_id: @directory.topic_id(name),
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

  # The coordinator of a group: the broker named by the group (or the first broker).
  # `naming:` (a node id) answers with that broker instead, to simulate a stale or moved coordinator.
  def find_coordinator(request, naming: nil)
    m = request.message
    key = request.version >= 4 ? m.coordinator_keys.first : m.key
    coordinator = @directory.broker(naming || (m.key_type == 1 ? @directory.txn_coordinator_node : @directory.coordinator_of(key)))
    return Messages::FindCoordinatorResponse.new(error_code: 0, node_id: coordinator.node_id, host: "127.0.0.1", port: coordinator.port) if request.version < 4
    entry = Messages::FindCoordinatorResponse::Coordinator.new(key: key, node_id: coordinator.node_id, host: "127.0.0.1",
      port: coordinator.port, error_code: 0)
    Messages::FindCoordinatorResponse.new(coordinators: [entry])
  end

  def coordinates?(group_id) = @directory.coordinator_of(group_id) == @node_id

  # A group this broker does not coordinate answers NOT_COORDINATOR; an unknown one is reported Dead (as classic brokers do).
  def describe_groups(request)
    groups = request.message.groups.map do |id|
      described = Messages::DescribeGroupsResponse::DescribedGroup
      group = @directory.groups[id]
      if !coordinates?(id) then described.new(error_code: 16, group_id: id)
      elsif group.nil? then described.new(group_id: id, group_state: "Dead")
      else
        members = group.members.map do |m|
          Messages::DescribeGroupsResponse::DescribedGroupMember.new(member_id: m.member_id,
            group_instance_id: m.group_instance_id, client_id: m.client_id, client_host: m.client_host,
            member_metadata: m.metadata || "".b, member_assignment: m.assignment || "".b)
        end
        described.new(group_id: id, group_state: group.state, protocol_type: group.protocol_type,
          protocol_data: group.protocol, members: members)
      end
    end
    Messages::DescribeGroupsResponse.new(groups: groups)
  end

  # Only the groups of Directory#consumer_groups exist; any other id is GROUP_ID_NOT_FOUND (as for a classic group on 4.0).
  def consumer_group_describe(request)
    described = Messages::ConsumerGroupDescribeResponse::DescribedGroup
    groups = request.message.group_ids.map do |id|
      if !coordinates?(id) then described.new(error_code: 16, group_id: id)
      else @directory.consumer_groups[id] || described.new(error_code: 69, error_message: "Group #{id} not found.", group_id: id)
      end
    end
    Messages::ConsumerGroupDescribeResponse.new(groups: groups)
  end

  def list_groups(request)
    states = request.version >= 4 ? request.message.states_filter : []
    listed = @directory.groups.values.select {|g| g.coordinator.nil? ? @node_id == @directory.brokers.first.node_id : g.coordinator == @node_id}
    listed = listed.select {|g| states.include?(g.state)} unless states.empty?
    groups = listed.map do |g|
      Messages::ListGroupsResponse::ListedGroup.new(group_id: g.id, protocol_type: g.protocol_type, group_state: g.state)
    end
    Messages::ListGroupsResponse.new(groups: groups)
  end

  def delete_groups(request)
    results = request.message.groups_names.map do |id|
      group = @directory.groups[id]
      code = if !coordinates?(id) then 16
      elsif group.nil? then 69
      elsif group.members.any? then 68
      else @directory.groups.delete(id) && 0
      end
      Messages::DeleteGroupsResponse::DeletableGroupResult.new(group_id: id, error_code: code)
    end
    Messages::DeleteGroupsResponse.new(results: results)
  end

  # A group's offsets (Admin tests). A commit with generation -1 and no member id is the "simple" commit: an unknown
  # group is created Empty, a group with members refuses it (UNKNOWN_MEMBER_ID).
  def offset_commit(request)
    m = request.message
    group = @directory.groups[m.group_id]
    topics = m.topics.map do |t|
      partitions = t.partitions.map do |p|
        code = if !coordinates?(m.group_id) then 16
        elsif group && group.members.any? then 25
        elsif @directory.topics[t.name].nil? then 3
        else
          group ||= @directory.add_group(m.group_id, state: "Empty")
          group.offsets[[t.name, p.partition_index]] = p.committed_offset
          0
        end
        Messages::OffsetCommitResponse::OffsetCommitResponsePartition.new(partition_index: p.partition_index, error_code: code)
      end
      Messages::OffsetCommitResponse::OffsetCommitResponseTopic.new(name: t.name, partitions: partitions)
    end
    Messages::OffsetCommitResponse.new(topics: topics)
  end

  def offset_fetch(request)
    m = request.message
    id = request.version >= 8 ? m.groups.first.group_id : m.group_id
    asked = request.version >= 8 ? m.groups.first.topics : m.topics
    group = @directory.groups[id]
    code = coordinates?(id) ? 0 : 16
    stored = (group && code.zero?) ? group.offsets : {}
    entries = if asked.nil? then stored.keys.group_by(&:first).map {|name, keys| [name, keys.map(&:last)]}
    else asked.map {|t| [t.name, t.partition_indexes]}
    end
    partition_class = request.version >= 8 ? Messages::OffsetFetchResponse::OffsetFetchResponsePartitions : Messages::OffsetFetchResponse::OffsetFetchResponsePartition
    topic_class = request.version >= 8 ? Messages::OffsetFetchResponse::OffsetFetchResponseTopics : Messages::OffsetFetchResponse::OffsetFetchResponseTopic
    topics = entries.map do |name, indexes|
      partitions = indexes.map do |i|
        partition_class.new(partition_index: i, committed_offset: stored.fetch([name, i], -1), committed_leader_epoch: -1,
          metadata: stored.key?([name, i]) ? "" : nil, error_code: 0)
      end
      topic_class.new(name: name, partitions: partitions)
    end
    if request.version >= 8
      Messages::OffsetFetchResponse.new(groups: [Messages::OffsetFetchResponse::OffsetFetchResponseGroup.new(group_id: id, topics: topics, error_code: code)])
    else
      Messages::OffsetFetchResponse.new(topics: topics, error_code: code)
    end
  end

  # OffsetDelete: a topic in a member's assignment (of a group that is not Empty) refuses with
  # GROUP_SUBSCRIBED_TO_TOPIC (86); an unknown group is GROUP_ID_NOT_FOUND.
  def offset_delete(request)
    m = request.message
    group = @directory.groups[m.group_id]
    group_code = if !coordinates?(m.group_id) then 16
    elsif group.nil? then 69
    else 0
    end
    topics = m.topics.map do |t|
      partitions = t.partitions.map do |p|
        code = if group_code.nonzero? then 0
        elsif group.state != "Empty" && group_subscribed?(group, t.name) then 86
        elsif !group.offsets.key?([t.name, p.partition_index]) then 3
        else group.offsets.delete([t.name, p.partition_index]) && 0
        end
        Messages::OffsetDeleteResponse::OffsetDeleteResponsePartition.new(partition_index: p.partition_index, error_code: code)
      end
      Messages::OffsetDeleteResponse::OffsetDeleteResponseTopic.new(name: t.name, partitions: partitions)
    end
    Messages::OffsetDeleteResponse.new(error_code: group_code, topics: group_code.zero? ? topics : [])
  end

  # Does a member of the group have the topic in its assignment?
  def group_subscribed?(group, topic)
    group.members.any? do |member|
      Protocol::ConsumerProtocol.decode_assignment(member.assignment).partitions.any? {|t, _| t == topic}
    end
  end

  # Resource type 2 is a topic, 4 a broker. A topic answers its configs (source 1) over a default (source 5); a
  # broker only answers about itself (INVALID_REQUEST otherwise), from directory.broker_configs (source 4).
  def describe_configs(request)
    results = request.message.resources.map do |resource|
      result = Messages::DescribeConfigsResponse::DescribeConfigsResult
      entry = Messages::DescribeConfigsResponse::DescribeConfigsResourceResult
      name = resource.resource_name
      keys = resource.configuration_keys
      configs = case resource.resource_type
      when 2
        next result.new(error_code: 3, error_message: "unknown topic", resource_type: 2, resource_name: name) unless @directory.topics.key?(name)
        {"cleanup.policy" => ["delete", 5]}.merge((@directory.topic_configs[name] || {}).transform_values {|v| [v, 1]})
      when 4
        next result.new(error_code: 42, error_message: "unexpected broker id", resource_type: 4, resource_name: name) unless name == @node_id.to_s
        @directory.broker_configs[@node_id].transform_values {|v| [v, 4]}
      else
        next result.new(error_code: 42, error_message: "unsupported resource type", resource_type: resource.resource_type, resource_name: name)
      end
      configs = configs.slice(*keys) unless keys.nil?
      result.new(resource_type: resource.resource_type, resource_name: name, configs: configs.map do |key, (value, source)|
        entry.new(name: key, value: key.include?("password") ? nil : value, config_source: source, is_sensitive: key.include?("password"))
      end)
    end
    Messages::DescribeConfigsResponse.new(results: results)
  end

  # Grows a topic to `count` partitions led by this broker: UNKNOWN_TOPIC_OR_PARTITION (3) for a missing topic,
  # INVALID_PARTITIONS (37) unless the count is above the current one. `validate_only` changes nothing.
  def create_partitions(request)
    message = request.message
    results = message.topics.map do |topic|
      current = @directory.topics[topic.name]
      code = if current.nil? then 3
      elsif topic.count <= current.size then 37
      else 0
      end
      @directory.topics[topic.name] = current + Array.new(topic.count - current.size) {@node_id} if code.zero? && !message.validate_only
      Messages::CreatePartitionsResponse::CreatePartitionsTopicResult.new(name: topic.name, error_code: code,
        error_message: (code.zero? ? nil : "fake broker says no"))
    end
    Messages::CreatePartitionsResponse.new(results: results)
  end

  # Applies SET (0), DELETE (1), APPEND (2) and SUBTRACT (3) to directory.topic_configs (topics) or directory.broker_configs (this broker only,
  # INVALID_REQUEST otherwise). A config named "bad.*" is INVALID_CONFIG (40) and nothing of the resource is applied.
  # The requests are kept in directory.config_changes. `validate_only` checks without applying.
  def incremental_alter_configs(request)
    message = request.message
    responses = message.resources.map do |resource|
      reply = Messages::IncrementalAlterConfigsResponse::AlterConfigsResourceResponse
      name = resource.resource_name
      table = case resource.resource_type
      when 2 then @directory.topics.key?(name) ? (@directory.topic_configs[name] ||= {}) : :unknown
      when 4 then name == @node_id.to_s ? @directory.broker_configs[@node_id] : :wrong_broker
      end
      code = if table == :unknown then 3
      elsif table == :wrong_broker || table.nil? then 42
      elsif resource.configs.any? {|c| c.name.start_with?("bad.")} then 40
      else 0
      end
      if code.zero? && !message.validate_only
        resource.configs.each do |c|
          case c.config_operation
          when 0 then table[c.name] = c.value
          when 1 then table.delete(c.name)
          when 2 then table[c.name] = [table[c.name], c.value].compact.join(",")
          when 3 then table[c.name] = table[c.name].to_s.split(",").reject {|v| c.value.split(",").include?(v)}.join(",")
          end
        end
      end
      reply.new(error_code: code, error_message: (code.zero? ? nil : "fake broker says no"),
        resource_type: resource.resource_type, resource_name: name)
    end
    Messages::IncrementalAlterConfigsResponse.new(responses: responses)
  end

  # DescribeCluster: the brokers of the directory, this broker as the controller. The authorized operations are
  # DESCRIBE (8) and ALTER (7) when asked for.
  def describe_cluster(request)
    brokers = @directory.brokers.map do |b|
      Messages::DescribeClusterResponse::DescribeClusterBroker.new(broker_id: b.node_id, host: "127.0.0.1", port: b.port,
        rack: (b.node_id == 1 ? "r1" : nil))
    end
    Messages::DescribeClusterResponse.new(cluster_id: "fake", controller_id: @node_id, brokers: brokers,
      cluster_authorized_operations: request.message.include_cluster_authorized_operations ? (1 << 7) | (1 << 8) : -2**31)
  end

  FakeAcl = Struct.new(:resource_type, :resource_name, :pattern_type, :principal, :host, :operation, :permission_type)

  # Does the ACL match the filter fields (-ish: 1 is "any" for the type fields, a nil string matches everything; pattern
  # type 2 "match" matches the literal and prefixed ACLs that apply to the name)?
  def acl_matches?(acl, f)
    return false unless f.resource_type_filter == 1 || f.resource_type_filter == acl.resource_type
    return false unless f.operation == 1 || f.operation == acl.operation
    return false unless f.permission_type == 1 || f.permission_type == acl.permission_type
    return false unless f.principal_filter.nil? || f.principal_filter == acl.principal
    return false unless f.host_filter.nil? || f.host_filter == acl.host
    name = f.resource_name_filter
    case f.pattern_type_filter
    when 1 then name.nil? || name == acl.resource_name
    when 2 then name.nil? || (acl.pattern_type == 3 ? name == acl.resource_name : name.start_with?(acl.resource_name))
    else acl.pattern_type == f.pattern_type_filter && (name.nil? || name == acl.resource_name)
    end
  end

  # The fake authorizer: ACLs live in directory.acls. A principal named "User:bad" or a resource named "bad" in a
  # creation is INVALID_REQUEST (42), a resource named "forbidden" is CLUSTER_AUTHORIZATION_FAILED (31); a resource name
  # "deny-all" in a describe filter answers SECURITY_DISABLED (54) for the whole request.
  def create_acls(request)
    results = request.message.creations.map do |c|
      result = Messages::CreateAclsResponse::AclCreationResult
      if c.principal == "User:bad" || c.resource_name == "bad" then result.new(error_code: 42, error_message: "fake broker says no")
      elsif c.resource_name == "forbidden" then result.new(error_code: 31, error_message: nil)
      else
        acl = FakeAcl.new(c.resource_type, c.resource_name, c.resource_pattern_type, c.principal, c.host, c.operation, c.permission_type)
        @directory.acls << acl unless @directory.acls.include?(acl)
        result.new(error_code: 0)
      end
    end
    Messages::CreateAclsResponse.new(results: results)
  end

  def describe_acls(request)
    f = request.message
    return Messages::DescribeAclsResponse.new(error_code: 54, error_message: "no authorizer") if f.resource_name_filter == "deny-all"
    matching = @directory.acls.select {|a| acl_matches?(a, f)}
    resources = matching.group_by {|a| [a.resource_type, a.resource_name, a.pattern_type]}.map do |(type, name, pattern), list|
      acls = list.map {|a| Messages::DescribeAclsResponse::AclDescription.new(principal: a.principal, host: a.host, operation: a.operation, permission_type: a.permission_type)}
      Messages::DescribeAclsResponse::DescribeAclsResource.new(resource_type: type, resource_name: name, pattern_type: pattern, acls: acls)
    end
    Messages::DescribeAclsResponse.new(resources: resources)
  end

  # A filter on the resource name "forbidden" answers CLUSTER_AUTHORIZATION_FAILED for that filter only.
  def delete_acls(request)
    results = request.message.filters.map do |f|
      result = Messages::DeleteAclsResponse::DeleteAclsFilterResult
      next result.new(error_code: 31, error_message: "not allowed") if f.resource_name_filter == "forbidden"
      matching = @directory.acls.select {|a| acl_matches?(a, f)}
      @directory.acls.reject! {|a| matching.include?(a)}
      result.new(matching_acls: matching.map do |a|
        Messages::DeleteAclsResponse::DeleteAclsMatchingAcl.new(resource_type: a.resource_type, resource_name: a.resource_name,
          pattern_type: a.pattern_type, principal: a.principal, host: a.host, operation: a.operation, permission_type: a.permission_type)
      end)
    end
    Messages::DeleteAclsResponse.new(filter_results: results)
  end

  # DeleteRecords moves the start offset of the partitions this broker leads (-1: the high watermark): UNKNOWN_TOPIC_OR_PARTITION
  # (3) for a missing one, NOT_LEADER_OR_FOLLOWER (6) for one another broker leads, OFFSET_OUT_OF_RANGE (1) for an offset
  # above the end of the log. An offset below the start is no error (a real broker keeps the start, as it does for
  # an offset equal to it).
  def delete_records(request)
    topics = request.message.topics.map do |t|
      partitions = t.partitions.map do |p|
        log = @directory.log(t.name, p.partition_index)
        leader = @directory.leader(t.name, p.partition_index)
        offset = p.offset == -1 ? log.high_watermark : p.offset
        code = if leader.nil? then 3
        elsif leader != @node_id then 6
        elsif offset > log.high_watermark then 1
        else 0
        end
        log.delete_before(offset) if code.zero? && offset > log.start_offset
        Messages::DeleteRecordsResponse::DeleteRecordsPartitionResult.new(partition_index: p.partition_index,
          low_watermark: code.zero? ? log.start_offset : -1, error_code: code)
      end
      Messages::DeleteRecordsResponse::DeleteRecordsTopicResult.new(name: t.name, partitions: partitions)
    end
    Messages::DeleteRecordsResponse.new(topics: topics)
  end

  # LeaveGroup v3+ (members): removes a member by member id, or a static one by group instance id (UNKNOWN_MEMBER_ID (25)
  # when the group has no such member, FENCED_INSTANCE_ID (82) when an instance id is held by another member id than the
  # one given). A group this broker does not coordinate answers NOT_COORDINATOR (16); for an unknown group every member
  # is UNKNOWN_MEMBER_ID, as a real broker answers.
  def leave_group(request)
    m = request.message
    group = @directory.groups[m.group_id]
    top = coordinates?(m.group_id) ? 0 : 16
    members = top.nonzero? ? [] : m.members.map do |identity|
      found = if group.nil? then nil
      elsif identity.group_instance_id
        group.members.find {|g| g.group_instance_id == identity.group_instance_id}
      else
        group.members.find {|g| g.member_id == identity.member_id}
      end
      code = if found.nil? then 25
      elsif identity.group_instance_id && !identity.member_id.empty? && identity.member_id != found.member_id then 82
      else 0
      end
      if code.zero?
        group.members.delete(found)
        group.state = "Empty" if group.members.empty?
        @directory.left_members << [m.group_id, found.member_id, found.group_instance_id]
      end
      Messages::LeaveGroupResponse::MemberResponse.new(member_id: identity.member_id, group_instance_id: identity.group_instance_id, error_code: code)
    end
    Messages::LeaveGroupResponse.new(error_code: top, members: members)
  end

  def init_producer_id(request)
    @directory.init_requests << request
    m = request.message
    if m.transactional_id.nil?
      if @directory.bump_epochs? && m.producer_id >= 0
        return Messages::InitProducerIdResponse.new(producer_id: m.producer_id, producer_epoch: m.producer_epoch + 1)
      end
      return Messages::InitProducerIdResponse.new(producer_id: @directory.new_producer_id, producer_epoch: 0)
    end
    code = txn_fault(22) || (txn_coordinates? ? 0 : 16)
    return Messages::InitProducerIdResponse.new(error_code: code) unless code.zero?
    code, producer_id, epoch = @directory.init_transactional(m.transactional_id, m.producer_id, m.producer_epoch, m.transaction_timeout_ms)
    Messages::InitProducerIdResponse.new(error_code: code, producer_id: producer_id, producer_epoch: epoch)
  end

  # Error codes the next requests of an API get instead of their normal answer (transaction tests): `fail_next(26, 51, 51)`
  # answers the next two EndTxn requests with CONCURRENT_TRANSACTIONS. A `nil` entry lets one request through.
  def fail_next(api_key, *codes)
    (@txn_faults ||= Hash.new {|h, k| h[k] = []})[api_key].concat(codes)
    self
  end
  public :fail_next

  def txn_fault(api_key) = (@txn_faults && @txn_faults[api_key].shift) || nil

  def txn_coordinates? = @directory.txn_coordinator_node == @node_id

  # AddPartitionsToTxn (24), AddOffsetsToTxn (25), EndTxn (26) and TxnOffsetCommit (28) of the fake transaction
  # coordinator, all recorded in directory.txn_requests. Every answer follows the checks of a real broker that matter to a
  # client: the coordinator is this broker (NOT_COORDINATOR), the producer id and epoch are the current ones
  # (PRODUCER_FENCED / INVALID_PRODUCER_EPOCH), the transaction is in a state that allows the call (INVALID_TXN_STATE).
  def transaction_request(request)
    m = request.message
    @directory.txn_requests << [request.api_key, m]
    id = request.api_key == 24 ? m.v3_and_below_transactional_id : m.transactional_id
    pid = request.api_key == 24 ? m.v3_and_below_producer_id : m.producer_id
    epoch = request.api_key == 24 ? m.v3_and_below_producer_epoch : m.producer_epoch
    txn = @directory.transaction(id)
    code = txn_fault(request.api_key)
    code ||= if !txn_coordinates? then 16
    elsif txn.nil? then 105
    elsif pid != txn.producer_id then 49
    elsif epoch < txn.epoch then 90
    elsif epoch > txn.epoch then 49
    end
    code ||= apply_transaction_request(request, txn)
    txn_response(request, code || 0, m)
  end

  def apply_transaction_request(request, txn)
    m = request.message
    case request.api_key
    when 24
      txn.state = :ongoing
      m.v3_and_below_topics.each do |t|
        t.partitions.each {|p| txn.partitions << [t.name, p] unless txn.partitions.include?([t.name, p])}
      end
      nil
    when 25
      txn.state = :ongoing
      txn.groups << m.group_id unless txn.groups.include?(m.group_id)
      nil
    when 26
      v2 = request.version >= 5
      return 48 if txn.state != :ongoing && !(v2 && !m.committed) # an empty transaction can only be aborted, in v2
      @directory.finish_txn(txn, m.committed ? :commit : :abort)
      txn.epoch += 1 if v2 # transaction protocol v2: every EndTxn bumps the epoch
      nil
    when 28
      if request.version >= 5 # transaction protocol v2: the group is added by the commit itself
        txn.state = :ongoing
        txn.groups << m.group_id unless txn.groups.include?(m.group_id)
      end
      return 48 unless txn.groups.include?(m.group_id)
      return 16 unless coordinates?(m.group_id)
      offsets = (txn.pending_offsets[m.group_id] ||= {})
      m.topics.each {|t| t.partitions.each {|p| offsets[[t.name, p.partition_index]] = p.committed_offset}}
      nil
    end
  end

  def txn_response(request, code, message)
    case request.api_key
    when 24
      Messages::AddPartitionsToTxnResponse.new(results_by_topic_v3_and_below: message.v3_and_below_topics.map do |t|
        Messages::AddPartitionsToTxnResponse::AddPartitionsToTxnTopicResult.new(name: t.name,
          results_by_partition: t.partitions.map do |p|
            Messages::AddPartitionsToTxnResponse::AddPartitionsToTxnPartitionResult.new(partition_index: p, partition_error_code: code)
          end)
      end)
    when 25 then Messages::AddOffsetsToTxnResponse.new(error_code: code)
    when 26
      txn = @directory.transaction(message.transactional_id)
      if request.version >= 5 && code.zero?
        Messages::EndTxnResponse.new(error_code: 0, producer_id: txn.producer_id, producer_epoch: txn.epoch)
      else
        Messages::EndTxnResponse.new(error_code: code)
      end
    when 28
      Messages::TxnOffsetCommitResponse.new(topics: message.topics.map do |t|
        Messages::TxnOffsetCommitResponse::TxnOffsetCommitResponseTopic.new(name: t.name, partitions: t.partitions.map do |p|
          Messages::TxnOffsetCommitResponse::TxnOffsetCommitResponsePartition.new(partition_index: p.partition_index, error_code: code)
        end)
      end)
    end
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
    txn = message.transactional_id && @directory.transaction(message.transactional_id)
    results = partitions.group_by(&:topic).map do |name, parts|
      responses = parts.map do |pc|
        code = codes[[pc.topic, pc.partition]]
        code ||= (@directory.leader(pc.topic, pc.partition) == @node_id ? nil : 6)
        code ||= produce_transaction_check(txn, pc, implicit_add: request.version >= 12) if message.transactional_id
        base = -1
        unless code
          size = @directory.records(pc.topic, pc.partition).size
          code, base = @directory.append(pc.topic, pc.partition, pc.batches)
          base ||= -1
          if txn && code.zero?
            @directory.records(pc.topic, pc.partition)[size..].each {|r| r.txn_id = txn.id; r.txn_number = txn.number}
          end
        end
        hint = code == 6 && @leader_hints ? @directory.leader(pc.topic, pc.partition) : nil
        current = hint && hint >= 0 ? Messages::ProduceResponse::LeaderIdAndEpoch.new(leader_id: hint,
          leader_epoch: @directory.log(pc.topic, pc.partition).leader_epoch) : Messages::ProduceResponse::LeaderIdAndEpoch.new
        Messages::ProduceResponse::PartitionProduceResponse.new(index: pc.partition, error_code: code, base_offset: base,
          current_leader: current)
      end
      Messages::ProduceResponse::TopicProduceResponse.new(name: name, partition_responses: responses)
    end
    return Disconnect.new if action.is_a?(ApplyThenDisconnect)
    return NoReply.new if message.acks.zero?
    endpoints = (@hint_endpoints || []).filter_map do |id|
      b = @directory.broker(id) or next
      Messages::ProduceResponse::NodeEndpoint.new(node_id: b.node_id, host: "127.0.0.1", port: b.port)
    end
    Messages::ProduceResponse.new(responses: results, throttle_time_ms: @throttle_ms || 0, node_endpoints: endpoints)
  end

  # A transactional Produce is accepted for the current producer epoch and a partition that is in the open transaction.
  # Produce v12 is transaction protocol v2: the partition is added to the transaction by the Produce itself.
  def produce_transaction_check(txn, part, implicit_add: false)
    return 105 if txn.nil?
    batch = part.batches.first
    return 49 if batch && batch.producer_id != txn.producer_id
    return 47 if batch && batch.producer_epoch < txn.epoch
    if implicit_add
      return 35 unless @transaction_version.to_i >= 2 # UNSUPPORTED_VERSION: Produce v12 in a transaction needs v2
      txn.state = :ongoing
      key = [part.topic, part.partition]
      txn.partitions << key unless txn.partitions.include?(key)
    end
    return 48 unless txn.partitions.include?([part.topic, part.partition])
    nil
  end

  def fetch(request, hook:)
    message = request.message
    parts = fetch_parts(message.topics, request.version)
    forgotten = fetch_forgotten(message.forgotten_topics_data, request.version)
    call = FetchCall.new(request: request, broker: self, partitions: parts, forgotten: forgotten,
      at: Process.clock_gettime(Process::CLOCK_MONOTONIC))
    @fetch_calls << call if hook
    action = hook ? @fetch_hook&.call(call) : nil
    return action if action && !action.is_a?(FetchFault)

    session, session_id, error = fetch_session(request, parts, forgotten)
    return Messages::FetchResponse.new(error_code: error, session_id: 0) if error
    all = session ? session.parts.values : parts
    deadline = call.at + message.max_wait_ms / 1000.0
    loop do
      response, bytes, errors = build_fetch_response(message, all, action.is_a?(FetchFault) ? action : nil, request.version, session)
      done = errors || bytes >= [message.min_bytes, 1].max || message.max_wait_ms.zero? ||
        Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
      if done
        response.session_id = session_id
        return response
      end
      sleep 0.005
    end
  end

  def fetch_parts(topics, version)
    topics.flat_map do |topic|
      by_id = version >= 13
      name = by_id ? @directory.topic_name(topic.topic_id) : topic.topic
      topic.partitions.map do |p|
        FetchPart.new(name, p.partition, p.fetch_offset, p.partition_max_bytes, p.current_leader_epoch,
          p.last_fetched_epoch, by_id ? topic.topic_id : nil)
      end
    end
  end

  def fetch_forgotten(topics, version)
    topics.flat_map do |topic|
      key = version >= 13 ? topic.topic_id : topic.topic
      topic.partitions.map {|partition| [key, partition]}
    end
  end

  # The session of a Fetch request (KIP-227), as [session, session id for the answer, error code]. Epoch -1 is a full
  # request without a session (it closes the one it names), 0 a full request that asks for one, anything else
  # continues session `session_id`, whose partitions it changes (the request's partitions are added or updated, the
  # forgotten ones removed). Before Fetch v7 there are no sessions.
  def fetch_session(request, parts, forgotten)
    message = request.message
    return [nil, 0, nil] if request.version < 7
    epoch = message.session_epoch
    if epoch == -1
      @fetch_sessions.delete(message.session_id)
      return [nil, 0, nil]
    end
    if epoch == 0
      return [nil, 0, nil] if @fetch_session_slots && @fetch_sessions.size >= @fetch_session_slots
      session = FetchSessionState.new(epoch: 1, parts: {}, reported: {})
      parts.each {|part| session.parts[[part.topic_id || part.topic, part.partition]] = part}
      id = (@next_session_id += 1)
      @fetch_sessions[id] = session
      return [session, id, nil]
    end
    if (code = @fetch_session_fault)
      @fetch_session_fault = nil
      return [nil, 0, code]
    end
    session = @fetch_sessions[message.session_id] or return [nil, 0, 70] # FETCH_SESSION_ID_NOT_FOUND
    return [nil, 0, 71] unless message.session_epoch == session.epoch # INVALID_FETCH_SESSION_EPOCH
    session.epoch = session.epoch == 2**31 - 1 ? 1 : session.epoch + 1
    forgotten.each {|key| session.parts.delete(key)}
    parts.each {|part| session.parts[[part.topic_id || part.topic, part.partition]] = part}
    [session, message.session_id, nil]
  end

  # [response, bytes of records, whether any partition carries an error]. With a session only the partitions that
  # have news are in the answer: records, an error, a diverging epoch, or another high watermark, last stable
  # offset or log start offset than the session last reported.
  def build_fetch_response(message, parts, fault, version = 12, session = nil)
    read_committed = message.isolation_level == 1
    total = 0
    errors = false
    topics = parts.group_by {|part| [part.topic, part.topic_id]}.map do |(name, id), group|
      partitions = group.filter_map do |part|
        tp = [part.topic, part.partition]
        leader = part.topic && @directory.leader(*tp)
        log = part.topic ? @directory.log(*tp) : FakeLog.new # an unknown id has no log (it answers UNKNOWN_TOPIC_ID)
        code = fault&.codes&.[](tp)
        code ||= if part.topic.nil? then 100 # UNKNOWN_TOPIC_ID
        elsif leader.nil? then 3
        elsif leader != @node_id && !@directory.replica?(part.topic, part.partition, @node_id) then 6
        elsif leader != @node_id then nil
        elsif part.epoch >= 0 && part.epoch < log.leader_epoch then 74
        elsif part.epoch > log.leader_epoch then 75
        end
        bytes = "".b
        aborted = []
        diverging = Messages::FetchResponse::EpochEndOffset.new
        if code.nil? && part.last_epoch.to_i >= 0
          # KIP-320: the log of the epoch the consumer last read must still reach its fetch offset.
          epoch, end_offset = log.end_offset_for_epoch(part.last_epoch)
          if epoch != part.last_epoch || end_offset < part.offset
            diverging = Messages::FetchResponse::EpochEndOffset.new(epoch: epoch, end_offset: end_offset)
            diverged = true
          end
        end
        unless code || diverged
          code, bytes, aborted = log.read(part.offset, part.max_bytes, read_committed: read_committed)
          cut = fault&.cut&.[](tp)
          cut = cut.call(part, bytes.bytesize) if cut.respond_to?(:call)
          bytes = bytes.byteslice(0, bytes.bytesize - cut) if cut&.positive?
        end
        code ||= 0 # a diverging answer carries no error
        marks = [log.high_watermark, log.last_stable_offset, log.start_offset]
        if session
          key = [part.topic_id || part.topic, part.partition]
          news = code != 0 || !bytes.empty? || diverged || session.reported[key] != marks
          session.reported[key] = marks
          next unless news
        end
        errors ||= code != 0
        total += bytes.bytesize
        preferred = (message.rack_id.to_s.empty? || leader != @node_id) ? nil : @directory.preferred_replica(*tp)
        # KIP-951 (Fetch v12+): NOT_LEADER_OR_FOLLOWER and FENCED_LEADER_EPOCH name the current leader and its epoch.
        current = Messages::FetchResponse::LeaderIdAndEpoch.new
        if @leader_hints && [6, 74].include?(code) && leader
          current = Messages::FetchResponse::LeaderIdAndEpoch.new(leader_id: leader, leader_epoch: log.leader_epoch)
        end
        Messages::FetchResponse::PartitionData.new(current_leader: current, partition_index: part.partition, error_code: code,
          high_watermark: marks[0], last_stable_offset: marks[1],
          log_start_offset: marks[2], diverging_epoch: diverging, records: bytes, preferred_read_replica: preferred || -1,
          aborted_transactions: aborted.map {|a| Messages::FetchResponse::AbortedTransaction.new(producer_id: a.producer_id, first_offset: a.first_offset)})
      end
      next if partitions.empty? && session
      if version >= 13
        Messages::FetchResponse::FetchableTopicResponse.new(topic_id: id, partitions: partitions)
      else
        Messages::FetchResponse::FetchableTopicResponse.new(topic: name, partitions: partitions)
      end
    end
    [Messages::FetchResponse.new(responses: topics.compact), total, errors]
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
        elsif p.current_leader_epoch >= 0 && p.current_leader_epoch < log.leader_epoch then 74
        elsif p.current_leader_epoch > log.leader_epoch then 75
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

  # OffsetsForLeaderEpoch (KIP-320): where the log of the asked epoch ends. The leader epoch of the request is checked
  # like Fetch checks it (FENCED_LEADER_EPOCH 74, UNKNOWN_LEADER_EPOCH 75).
  def offset_for_leader_epoch(request)
    message = request.message
    @epoch_calls << request
    topics = message.topics.map do |topic|
      partitions = topic.partitions.map do |p|
        log = @directory.log(topic.topic, p.partition)
        leader = @directory.leader(topic.topic, p.partition)
        code = if leader.nil? then 3
        elsif leader != @node_id && !@directory.replica?(topic.topic, p.partition, @node_id) then 6
        elsif p.current_leader_epoch >= 0 && p.current_leader_epoch < log.leader_epoch then 74
        elsif p.current_leader_epoch > log.leader_epoch then 75
        else 0
        end
        epoch, end_offset = code.zero? ? log.end_offset_for_epoch(p.leader_epoch) : [-1, -1]
        Messages::OffsetForLeaderEpochResponse::EpochEndOffset.new(error_code: code, partition: p.partition,
          leader_epoch: epoch, end_offset: end_offset)
      end
      Messages::OffsetForLeaderEpochResponse::OffsetForLeaderTopicResult.new(topic: topic.topic, partitions: partitions)
    end
    Messages::OffsetForLeaderEpochResponse.new(topics: topics)
  end
end
