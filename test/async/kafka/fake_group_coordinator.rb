# frozen_string_literal: true

require "securerandom"
require_relative "fake_broker"
require_relative "fake_consumer_protocol"

# The group coordinator side of a FakeBroker cluster: FindCoordinator, JoinGroup (member id assignment, leader
# election, protocol selection, a rebalance barrier that waits for every known member or the rebalance timeout),
# SyncGroup, Heartbeat, LeaveGroup, OffsetCommit and OffsetFetch with the generation checks of a real broker,
# static membership (KIP-345), session expiry, and scripted faults. One instance serves every broker given to it;
# `move_to` makes another broker the coordinator.
#
# `log` (an Array) receives [event, client_id, ...] for the requests that matter for ordering tests.
class FakeGroupCoordinator
  include FakeConsumerProtocol

  Messages = Async::Kafka::Protocol::Messages
  Member = Struct.new(:member_id, :instance_id, :client_id, :protocols, :session_timeout, :rebalance_timeout, :last_seen,
    :join_waiter, :assignment, keyword_init: true)
  Group = Struct.new(:id, :state, :generation, :members, :pending, :leader, :protocol, :offsets, :sync_waiters,
    :rebalance_started, :timer_token, :cmembers, :cepoch, :csignature, keyword_init: true)
  Fault = Struct.new(:api_key, :kind, :value, :remaining, :only)

  attr_reader :groups, :log, :broker
  attr_accessor :initial_delay, :require_known_member_id

  def initialize(brokers, parent:, log: [], clock: -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)},
    initial_delay: 0.05, require_known_member_id: true, sweep_interval: 0.02)
    @brokers = Array(brokers)
    @broker = @brokers.first
    @parent = parent
    @log = log
    @clock = clock
    @initial_delay = initial_delay
    @require_known_member_id = require_known_member_id
    @groups = Hash.new do |h, id|
      h[id] = Group.new(id: id, state: :empty, generation: 0, members: {}, pending: {}, offsets: {}, sync_waiters: {},
        cmembers: {}, cepoch: 0)
    end
    @faults = []
    @counts = Hash.new(0)
    @brokers.each {|b| install(b)}
    @sweeper = parent.async(transient: true) do
      loop do
        sleep sweep_interval
        sweep
      end
    end
  end

  def stop = @sweeper&.stop

  def add_broker(broker)
    @brokers << broker
    install(broker)
  end

  def move_to(broker) = @broker = broker
  def group(id) = @groups[id]
  def request_count(api_key) = @counts[api_key]

  # Scripted faults: the next `times` requests of `api_key` (matching `only`, a ->(request) {} predicate) get an
  # error response with `code`, are delayed, or have their connection dropped.
  def fail(api_key, code, times: 1, only: nil) = @faults << Fault.new(api_key, :error, code, times, only)
  def delay(api_key, seconds, times: 1, only: nil) = @faults << Fault.new(api_key, :delay, seconds, times, only)
  def disconnect(api_key, times: 1, only: nil) = @faults << Fault.new(api_key, :disconnect, nil, times, only)

  def clear_faults = @faults.clear

  # Expires members whose session ran out, like the broker's heartbeat purgatory.
  def sweep
    sweep_consumer_members
    @groups.each_value do |g|
      expired = g.members.values.select {|m| @clock.call - m.last_seen > m.session_timeout && !m.join_waiter}
      next if expired.empty?
      expired.each {|m| g.members.delete(m.member_id)}
      @log << [:expired, *expired.map(&:member_id)]
      begin_rebalance(g)
    end
  end

  def member_ids(group_id) = @groups[group_id].members.keys
  def generation(group_id) = @groups[group_id].generation

  def assignment_of(group_id, member_id)
    bytes = @groups[group_id].members[member_id]&.assignment
    bytes && Async::Kafka::Protocol::ConsumerProtocol.decode_assignment(bytes).partitions
  end

  # {member label (instance id or member id) => [[topic, partition], ...]}
  def assignments(group_id)
    g = @groups[group_id]
    g.members.values.to_h do |m|
      [m.instance_id || m.member_id, m.assignment ? Async::Kafka::Protocol::ConsumerProtocol.decode_assignment(m.assignment).partitions : []]
    end
  end

  private

  def install(broker)
    {10 => :find_coordinator, 11 => :join, 12 => :heartbeat, 13 => :leave, 14 => :sync, 8 => :offset_commit,
     9 => :offset_fetch, 68 => :consumer_heartbeat}.each do |key, name|
      broker.on(key) do |request|
        @counts[key] += 1
        fault = take_fault(key, request)
        next fault if fault
        next not_coordinator(key, request) if key != 10 && broker != @broker
        send(name, request)
      end
    end
  end

  def take_fault(key, request)
    fault = @faults.find {|f| f.api_key == key && f.remaining.positive? && (f.only.nil? || f.only.call(request))}
    return nil unless fault
    fault.remaining -= 1
    case fault.kind
    when :error then error_response(key, request, fault.value)
    when :disconnect then FakeBroker::Disconnect.new
    when :delay
      sleep fault.value
      nil
    end
  end

  def not_coordinator(key, request) = error_response(key, request, 16)

  def error_response(key, request, code)
    m = request.message
    v = request.version
    case key
    when 10
      coordinator = Messages::FindCoordinatorResponse::Coordinator.new(key: m.coordinator_keys.first || m.key, error_code: code)
      return Messages::FindCoordinatorResponse.new(error_code: code) if v < 4
      Messages::FindCoordinatorResponse.new(coordinators: [coordinator])
    when 11 then Messages::JoinGroupResponse.new(error_code: code, generation_id: -1, member_id: "", leader: "", protocol_name: v >= 7 ? nil : "")
    when 12 then Messages::HeartbeatResponse.new(error_code: code)
    when 13 then Messages::LeaveGroupResponse.new(error_code: code)
    when 68 then Messages::ConsumerGroupHeartbeatResponse.new(error_code: code, error_message: "scripted fault", member_id: m.member_id, member_epoch: m.member_epoch)
    when 14 then Messages::SyncGroupResponse.new(error_code: code)
    when 8
      topics = m.topics.map do |t|
        Messages::OffsetCommitResponse::OffsetCommitResponseTopic.new(name: t.name, partitions: t.partitions.map do |p|
          Messages::OffsetCommitResponse::OffsetCommitResponsePartition.new(partition_index: p.partition_index, error_code: code)
        end)
      end
      Messages::OffsetCommitResponse.new(topics: topics)
    when 9
      if v >= 8
        group = Messages::OffsetFetchResponse::OffsetFetchResponseGroup.new(group_id: m.groups.first.group_id, error_code: code)
        Messages::OffsetFetchResponse.new(groups: [group])
      else
        Messages::OffsetFetchResponse.new(error_code: code)
      end
    end
  end

  # ---- FindCoordinator ----

  def find_coordinator(request)
    m = request.message
    key = request.version >= 4 ? m.coordinator_keys.first : m.key
    if request.version < 4
      return Messages::FindCoordinatorResponse.new(error_code: 0, node_id: @broker.node_id, host: "127.0.0.1",
        port: @broker.port)
    end
    coordinator = Messages::FindCoordinatorResponse::Coordinator.new(key: key, node_id: @broker.node_id,
      host: "127.0.0.1", port: @broker.port, error_code: 0)
    Messages::FindCoordinatorResponse.new(coordinators: [coordinator])
  end

  # ---- JoinGroup ----

  def join(request)
    m = request.message
    g = @groups[m.group_id]
    client = request.client_id
    @log << [:join, client]
    member_id = m.member_id
    instance = m.group_instance_id
    existing = instance && g.members.values.find {|x| x.instance_id == instance}
    if existing && !member_id.empty? && member_id != existing.member_id
      return join_error(request, 82)
    end
    if existing && member_id.empty?
      return static_rejoin(request, g, existing)
    end
    if member_id.empty?
      if @require_known_member_id && !instance && request.version >= 4
        id = "#{client}-#{SecureRandom.hex(4)}"
        g.pending[id] = true
        return join_error(request, 79, member_id: id)
      end
      member_id = "#{instance || client}-#{SecureRandom.hex(4)}"
    elsif !g.members.key?(member_id) && !g.pending.key?(member_id)
      return join_error(request, 25)
    end
    g.pending.delete(member_id)
    add_member(g, request, member_id)
  end

  def join_error(request, code, member_id: "")
    Messages::JoinGroupResponse.new(error_code: code, generation_id: -1, member_id: member_id, leader: "",
      protocol_name: request.version >= 7 ? nil : "")
  end

  def add_member(g, request, member_id)
    m = request.message
    member = g.members[member_id] ||= Member.new(member_id: member_id, instance_id: m.group_instance_id,
      client_id: request.client_id)
    member.protocols = m.protocols.map {|p| [p.name, p.metadata]}
    member.session_timeout = m.session_timeout_ms / 1000.0
    member.rebalance_timeout = m.rebalance_timeout_ms / 1000.0
    member.last_seen = @clock.call
    waiter = Thread::Queue.new
    member.join_waiter = waiter
    begin_rebalance(g) unless g.state == :preparing
    maybe_complete(g)
    waiter.pop
  end

  # A known static member comes back with a new member id. With nothing changed (and it not being the leader)
  # the group keeps its generation and assignment; otherwise it is a normal rebalance.
  def static_rejoin(request, g, old)
    m = request.message
    same = old.protocols == m.protocols.map {|p| [p.name, p.metadata]}
    new_id = "#{old.instance_id}-#{SecureRandom.hex(4)}"
    g.members.delete(old.member_id)
    member = old.dup
    member.member_id = new_id
    member.last_seen = @clock.call
    g.members[new_id] = member
    @log << [:static_rejoin, request.client_id, same, g.state]
    if g.state == :stable && same && g.leader != old.member_id
      member.protocols = m.protocols.map {|p| [p.name, p.metadata]}
      return join_response(g, member, leader: false)
    end
    g.leader = nil if g.leader == old.member_id
    add_member(g, request, new_id)
  end

  def begin_rebalance(g)
    waiters = g.sync_waiters.values
    g.sync_waiters = {}
    waiters.each {|w| w << Messages::SyncGroupResponse.new(error_code: 27)}
    if g.members.empty?
      g.state = :empty
      g.generation += 1
      return
    end
    g.state = :preparing
    g.rebalance_started = @clock.call
    token = g.timer_token = Object.new
    timeout = g.members.values.map(&:rebalance_timeout).max
    @parent.async(transient: true) do
      sleep @initial_delay
      maybe_complete(g) if g.timer_token.equal?(token)
      sleep [timeout - @initial_delay, 0].max
      complete_join(g) if g.timer_token.equal?(token) && g.state == :preparing
    end
  end

  def maybe_complete(g)
    return unless g.state == :preparing
    return unless g.members.values.all?(&:join_waiter)
    return if @clock.call < g.rebalance_started + (g.generation.zero? ? @initial_delay : 0)
    complete_join(g)
  end

  def complete_join(g)
    g.members.delete_if {|_, m| m.join_waiter.nil?}
    g.timer_token = nil
    if g.members.empty?
      g.state = :empty
      g.generation += 1
      return
    end
    g.generation += 1
    g.protocol = select_protocol(g)
    g.leader = g.members.keys.first unless g.members.key?(g.leader)
    g.state = :awaiting_sync
    g.members.each_value {|m| m.assignment = nil}
    g.members.each_value do |m|
      waiter = m.join_waiter
      m.join_waiter = nil
      m.last_seen = @clock.call
      waiter << join_response(g, m, leader: m.member_id == g.leader)
    end
  end

  def select_protocol(g)
    candidates = g.members.values.map {|m| m.protocols.map(&:first)}.reduce(:&)
    votes = Hash.new(0)
    g.members.each_value {|m| votes[(m.protocols.map(&:first) & candidates).first] += 1}
    votes.max_by {|_, n| n}&.first
  end

  def join_response(g, member, leader:)
    members = if leader
      g.members.values.map do |x|
        Messages::JoinGroupResponse::JoinGroupResponseMember.new(member_id: x.member_id, group_instance_id: x.instance_id,
          metadata: x.protocols.to_h.fetch(g.protocol) {"".b})
      end
    else
      []
    end
    Messages::JoinGroupResponse.new(error_code: 0, generation_id: g.generation, protocol_type: "consumer",
      protocol_name: g.protocol, leader: g.leader, member_id: member.member_id, members: members)
  end

  # ---- SyncGroup ----

  def sync(request)
    m = request.message
    g = @groups[m.group_id]
    @log << [:sync, request.client_id]
    return sync_error(82) if fenced?(g, m.group_instance_id, m.member_id)
    member = g.members[m.member_id]
    return sync_error(25) unless member
    return sync_error(22) if m.generation_id != g.generation
    return sync_error(27) if g.state == :preparing
    member.last_seen = @clock.call
    case g.state
    when :stable then Messages::SyncGroupResponse.new(error_code: 0, assignment: member.assignment || "".b)
    when :awaiting_sync
      if m.member_id == g.leader
        m.assignments.each {|a| g.members[a.member_id]&.assignment = a.assignment}
        g.state = :stable
        waiters = g.sync_waiters
        g.sync_waiters = {}
        waiters.each do |id, w|
          w << Messages::SyncGroupResponse.new(error_code: 0, assignment: g.members[id]&.assignment || "".b)
        end
        Messages::SyncGroupResponse.new(error_code: 0, assignment: member.assignment || "".b)
      else
        waiter = g.sync_waiters[m.member_id] = Thread::Queue.new
        waiter.pop
      end
    else sync_error(25)
    end
  end

  # A request that carries a group instance id whose current member id is another one comes from a replaced
  # (fenced) static member, whatever else is wrong with it.
  def fenced?(g, instance, member_id)
    return false unless instance
    current = g.members.values.find {|x| x.instance_id == instance}
    current && current.member_id != member_id
  end

  def sync_error(code) = Messages::SyncGroupResponse.new(error_code: code)

  # ---- Heartbeat ----

  def heartbeat(request)
    m = request.message
    g = @groups[m.group_id]
    return Messages::HeartbeatResponse.new(error_code: 82) if fenced?(g, m.group_instance_id, m.member_id)
    member = g.members[m.member_id]
    return Messages::HeartbeatResponse.new(error_code: 25) unless member
    return Messages::HeartbeatResponse.new(error_code: 22) if m.generation_id != g.generation && g.state != :preparing
    member.last_seen = @clock.call
    Messages::HeartbeatResponse.new(error_code: g.state == :preparing ? 27 : 0)
  end

  # ---- LeaveGroup ----

  def leave(request)
    m = request.message
    g = @groups[m.group_id]
    @log << [:leave, request.client_id]
    identities = request.version >= 3 ? m.members : [Struct.new(:member_id, :group_instance_id).new(m.member_id, nil)]
    results = identities.map do |ident|
      member = g.members[ident.member_id]
      code = member ? 0 : 25
      g.members.delete(ident.member_id) if member
      Messages::LeaveGroupResponse::MemberResponse.new(member_id: ident.member_id, group_instance_id: ident.group_instance_id, error_code: code)
    end
    begin_rebalance(g) if results.any? {|r| r.error_code.zero?}
    maybe_complete(g)
    Messages::LeaveGroupResponse.new(error_code: 0, members: results)
  end

  # ---- offsets ----

  def offset_commit(request)
    m = request.message
    g = @groups[m.group_id]
    @log << [:commit, request.client_id, m.topics.flat_map {|t| t.partitions.map {|p| [t.name, p.partition_index, p.committed_offset]}}]
    code = commit_check(g, m)
    topics = m.topics.map do |t|
      parts = t.partitions.map do |p|
        g.offsets[[t.name, p.partition_index]] = p.committed_offset if code.zero?
        Messages::OffsetCommitResponse::OffsetCommitResponsePartition.new(partition_index: p.partition_index, error_code: code)
      end
      Messages::OffsetCommitResponse::OffsetCommitResponseTopic.new(name: t.name, partitions: parts)
    end
    Messages::OffsetCommitResponse.new(topics: topics)
  end

  def commit_check(g, m)
    consumed = consumer_commit_check(g, m)
    return consumed unless consumed.nil?
    generation = m.generation_id_or_member_epoch
    if generation >= 0 || !m.member_id.empty? || m.group_instance_id
      return 82 if fenced?(g, m.group_instance_id, m.member_id)
      member = g.members[m.member_id]
      return 25 unless member
      return 27 if g.state == :awaiting_sync
      return 22 if generation != g.generation
      member.last_seen = @clock.call
      0
    else
      g.state == :empty ? 0 : 25
    end
  end

  def offset_fetch(request)
    m = request.message
    if request.version >= 8
      groups = m.groups.map do |entry|
        g = @groups[entry.group_id]
        @log << [:offset_fetch_member, entry.group_id, entry.member_id, entry.member_epoch] if request.version >= 9 && entry.member_id
        check = consumer_fetch_check(g, entry.member_id, entry.member_epoch)
        next Messages::OffsetFetchResponse::OffsetFetchResponseGroup.new(group_id: entry.group_id, topics: [], error_code: check) unless check.zero?
        topics = (entry.topics || []).map do |t|
          Messages::OffsetFetchResponse::OffsetFetchResponseTopics.new(name: t.name, partitions: t.partition_indexes.map do |p|
            Messages::OffsetFetchResponse::OffsetFetchResponsePartitions.new(partition_index: p,
              committed_offset: g.offsets.fetch([t.name, p], -1), committed_leader_epoch: -1, metadata: "", error_code: 0)
          end)
        end
        Messages::OffsetFetchResponse::OffsetFetchResponseGroup.new(group_id: entry.group_id, topics: topics, error_code: 0)
      end
      Messages::OffsetFetchResponse.new(groups: groups)
    else
      g = @groups[m.group_id]
      topics = m.topics.map do |t|
        Messages::OffsetFetchResponse::OffsetFetchResponseTopic.new(name: t.name, partitions: t.partition_indexes.map do |p|
          Messages::OffsetFetchResponse::OffsetFetchResponsePartition.new(partition_index: p,
            committed_offset: g.offsets.fetch([t.name, p], -1), committed_leader_epoch: -1, metadata: "", error_code: 0)
        end)
      end
      Messages::OffsetFetchResponse.new(topics: topics, error_code: 0)
    end
  end
end
