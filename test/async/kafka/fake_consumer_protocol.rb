# frozen_string_literal: true

require "digest"
require "set"

# The KIP-848 half of FakeGroupCoordinator (mixed into it): ConsumerGroupHeartbeat (API 68) with member epochs,
# a target assignment computed by the broker (the "range" assignor over the subscribed topics, members in the
# order of their ids), incremental reconciliation (a partition moves to its new owner only after the old owner
# reported that it no longer owns it) and the fencing errors. OffsetCommit / OffsetFetch of such members carry the
# member epoch (STALE_MEMBER_EPOCH / FENCED_MEMBER_EPOCH / UNKNOWN_MEMBER_ID).
#
# Simplifications: a heartbeat whose epoch differs from the member's is always FENCED_MEMBER_EPOCH (the real broker
# also accepts the previous epoch), the assignor option is recorded but "uniform" and "range" give the same result,
# and a member that stops heartbeating is dropped after `consumer_session_timeout` seconds (a static member that
# left with epoch -2 as well; until then it keeps its partitions).
module FakeConsumerProtocol
  Messages = Async::Kafka::Protocol::Messages
  CMember = Struct.new(:member_id, :instance_id, :client_id, :epoch, :subscribed, :assigned, :revoking, :owned,
    :sent, :assignor, :rebalance_timeout, :last_seen, :left, :regex, keyword_init: true)

  FENCED = 110
  UNKNOWN_MEMBER = 25
  STALE = 113
  UNRELEASED = 111
  INVALID_REGEX = 128

  # consumer_reject_regex: answer a heartbeat that carries a regex with INVALID_REGULAR_EXPRESSION (the RE2 refusal).
  attr_accessor :consumer_heartbeat_interval, :consumer_session_timeout, :consumer_reject_regex

  def consumer_members(group_id) = @groups[group_id].cmembers

  # {member label (instance id or member id) => [[topic, partition], ...]} as the broker has them assigned.
  def consumer_assignments(group_id)
    @groups[group_id].cmembers.values.to_h {|m| [m.instance_id || m.member_id, m.assigned.to_a.sort]}
  end

  def consumer_epoch(group_id) = @groups[group_id].cepoch

  # The next heartbeat of the member is answered FENCED_MEMBER_EPOCH (its epoch was bumped behind its back).
  def fence_consumer(group_id, member_id) = @groups[group_id].cmembers.fetch(member_id).epoch += 1000

  # The member is forgotten: its next request is answered UNKNOWN_MEMBER_ID.
  def expire_consumer(group_id, member_id)
    @groups[group_id].cmembers.delete(member_id)
    bump_group_epoch(@groups[group_id])
  end

  private

  def topic_id_for(name) = Digest::MD5.digest(name)

  def topic_name_for(id)
    @brokers.first.directory.topics.keys.find {|name| topic_id_for(name) == id}
  end

  def consumer_group?(g) = !g.cmembers.empty?

  # ---- ConsumerGroupHeartbeat ----

  def consumer_heartbeat(request)
    m = request.message
    g = @groups[m.group_id]
    @log << [:consumer_heartbeat, request.client_id, m.member_epoch]
    return chb_error(INVALID_REGEX, m, "invalid regex") if consumer_reject_regex && !m.subscribed_topic_regex.to_s.empty?
    return chb_error(UNKNOWN_MEMBER, m, "empty member id") if m.member_id.nil? || m.member_id.empty?
    return consumer_leave(g, m) if m.member_epoch.negative?
    return consumer_join(g, m, request) if m.member_epoch.zero?
    member = g.cmembers[m.member_id] or return chb_error(UNKNOWN_MEMBER, m, "unknown member")
    return chb_error(FENCED, m, "fenced member epoch") if m.member_epoch != member.epoch
    consumer_update(g, member, m)
  end

  def chb_error(code, m, message)
    Messages::ConsumerGroupHeartbeatResponse.new(error_code: code, error_message: message, member_id: m.member_id,
      member_epoch: m.member_epoch)
  end

  def consumer_join(g, m, request)
    raise "ConsumerGroupHeartbeat without subscribed_topic_names on join" if m.subscribed_topic_names.nil?
    member = g.cmembers[m.member_id]
    if member.nil?
      other = m.instance_id && g.cmembers.values.find {|x| x.instance_id == m.instance_id}
      if other && !other.left
        return chb_error(UNRELEASED, m, "the instance id is used by another member")
      end
      member = CMember.new(member_id: m.member_id, instance_id: m.instance_id, client_id: request.client_id,
        assigned: Set.new, revoking: Set.new, owned: Set.new)
      if other # a static member that left comes back under a new member id: it keeps its place
        g.cmembers.delete(other.member_id)
        member.assigned = other.assigned
        member.epoch = other.epoch
      end
      g.cmembers[m.member_id] = member
    else
      member.sent = nil # a rejoin: the assignment is sent again
    end
    member.left = false
    member.epoch ||= 0
    member.owned = Set.new
    member.rebalance_timeout = m.rebalance_timeout_ms
    member.assignor = m.server_assignor
    consumer_update(g, member, m, joining: true)
  end

  def consumer_leave(g, m)
    member = g.cmembers[m.member_id] or return chb_error(UNKNOWN_MEMBER, m, "unknown member")
    if m.member_epoch == -2 && member.instance_id
      member.left = true
      member.last_seen = @clock.call
    else
      g.cmembers.delete(m.member_id)
      bump_group_epoch(g)
    end
    Messages::ConsumerGroupHeartbeatResponse.new(error_code: 0, member_id: m.member_id, member_epoch: m.member_epoch)
  end

  def consumer_update(g, member, m, joining: false)
    member.last_seen = @clock.call
    member.subscribed = m.subscribed_topic_names.sort if m.subscribed_topic_names
    member.regex = (m.subscribed_topic_regex.empty? ? nil : m.subscribed_topic_regex) if m.subscribed_topic_regex
    member.owned = Set.new(owned_partitions(m.topic_partitions)) if m.topic_partitions
    member.revoking &= member.owned if m.topic_partitions
    bump_group_epoch(g) if group_signature(g) != g.csignature || joining
    reconcile_member(g, member)
    assignment = member.assigned.to_a.sort
    answer = nil
    if member.sent != assignment
      member.sent = assignment
      answer = Messages::ConsumerGroupHeartbeatResponse::Assignment.new(topic_partitions: assignment
        .group_by(&:first).map do |topic, pairs|
        Messages::ConsumerGroupHeartbeatResponse::TopicPartitions.new(topic_id: topic_id_for(topic), partitions: pairs.map(&:last))
      end)
    end
    Messages::ConsumerGroupHeartbeatResponse.new(error_code: 0, member_id: member.member_id, member_epoch: member.epoch,
      heartbeat_interval_ms: ((consumer_heartbeat_interval || 0.05) * 1000).round, assignment: answer)
  end

  def owned_partitions(topic_partitions)
    topic_partitions.flat_map do |tp|
      name = topic_name_for(tp.topic_id) or raise "unknown topic id in the owned partitions"
      tp.partitions.map {|p| [name, p]}
    end
  end

  # ---- the target assignment and the reconciliation of one member ----

  def group_signature(g)
    g.cmembers.values.map {|x| [x.member_id, subscription_of(x)]}.sort_by(&:first)
  end

  def bump_group_epoch(g)
    g.csignature = group_signature(g)
    g.cepoch += 1
  end

  # The topics of a member: its names plus the topics its regex matches in the whole name (what the broker resolves).
  def subscription_of(member)
    return member.subscribed unless member.regex
    pattern = Regexp.new("\\A(?:#{member.regex})\\z")
    matched = @brokers.first.directory.topics.keys.select {|name| pattern.match?(name)}
    ((member.subscribed || []) + matched).uniq.sort
  end

  # {member_id => Set of [topic, partition]}: every topic's partitions in contiguous chunks over its subscribers.
  def target_assignment(g)
    members = g.cmembers.values.sort_by(&:member_id)
    result = members.to_h {|x| [x.member_id, Set.new]}
    topics = members.flat_map {|x| subscription_of(x) || []}.uniq.sort
    topics.each do |topic|
      count = @brokers.first.directory.topics[topic]&.size or next
      subs = members.select {|x| subscription_of(x)&.include?(topic)}
      next if subs.empty?
      per, extra = count.divmod(subs.size)
      start = 0
      subs.each_with_index do |x, i|
        n = per + (i < extra ? 1 : 0)
        n.times {|k| result[x.member_id] << [topic, start + k]}
        start += n
      end
    end
    result
  end

  def reconcile_member(g, member)
    target = target_assignment(g).fetch(member.member_id)
    others_hold = g.cmembers.values.reject {|x| x.equal?(member)}.flat_map {|x| (x.assigned | x.revoking).to_a}.to_set
    to_revoke = member.assigned - target
    if !to_revoke.empty? && !(member.owned & to_revoke).empty?
      # told to give them up first; the epoch does not move until it says it did
      member.revoking |= to_revoke
      member.assigned &= target
      return
    end
    member.revoking -= to_revoke
    member.assigned = (member.assigned & target) | (target - others_hold)
    member.epoch = g.cepoch
  end

  def sweep_consumer_members
    @groups.each_value do |g|
      expired = g.cmembers.values.select {|x| @clock.call - (x.last_seen || @clock.call) > (consumer_session_timeout || 5)}
      next if expired.empty?
      expired.each {|x| g.cmembers.delete(x.member_id)}
      @log << [:consumer_expired, *expired.map(&:member_id)]
      bump_group_epoch(g)
    end
  end

  # ---- offsets of consumer-protocol members ----

  # nil when the request is not from a member of a consumer-protocol group (the classic checks apply).
  def consumer_commit_check(g, m)
    return nil unless consumer_group?(g)
    return 0 if m.member_id.empty? && m.generation_id_or_member_epoch.negative? # an admin-like commit
    member = g.cmembers[m.member_id] or return UNKNOWN_MEMBER
    epoch = m.generation_id_or_member_epoch
    return(epoch > member.epoch ? FENCED : STALE) if epoch != member.epoch
    member.last_seen = @clock.call
    0
  end

  def consumer_fetch_check(g, member_id, member_epoch)
    return 0 if member_id.nil? || member_id.empty?
    member = g.cmembers[member_id] or return UNKNOWN_MEMBER
    member_epoch == member.epoch ? 0 : STALE
  end
end
