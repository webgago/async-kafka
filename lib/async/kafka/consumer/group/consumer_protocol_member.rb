# frozen_string_literal: true

require "async"
require "securerandom"

require_relative "../../errors"
require_relative "../../retry"
require_relative "../../runtime"
require_relative "../../wakeup"
require_relative "../../protocol"
require_relative "settings"
require_relative "coordinator"
require_relative "committer"
require_relative "re2_pattern"
require_relative "../../instrumentation"

module Async
  module Kafka
    class Consumer
      module Group
        # Membership in one consumer group with the next-generation protocol of KIP-848 (`group_protocol: :consumer`,
        # experimental). It offers the Consumer, the Fetcher and the Processor the same interface as Member (the
        # classic protocol), so the Consumer picks one of the two (see Consumer#group_member).
        #
        # What differs from the classic protocol:
        # * One request does it all: ConsumerGroupHeartbeat. It joins (member epoch 0), keeps the membership alive,
        #   sends the subscription when it changes, carries the answer to a new assignment and leaves (epoch -1, or -2
        #   for a static member). There is no JoinGroup/SyncGroup barrier: the member id is chosen by the client.
        # * The broker computes the assignment (group_remote_assignor: "uniform" or "range") and sends the target
        #   assignment with the heartbeat response, as topic ids and partitions. Metadata maps the ids to names.
        # * Rebalancing is incremental. The partitions that stay keep being fetched; only the difference between the
        #   owned and the target assignment is revoked (`on_revoked`, with just those partitions) and added
        #   (`on_assigned`, with just those). The member acknowledges by sending the partitions it owns in its next
        #   heartbeat, which lets the broker hand the revoked partitions to their new owners.
        # * The generation of the classic protocol is the member epoch here (it is what OffsetCommit and OffsetFetch
        #   v9+ carry).
        # * The heartbeat interval comes from the broker's response; session timeouts are the broker's business.
        #
        # Two fibers, like Member: the heartbeat fiber (one request in flight, never blocked by callbacks) and the
        # member fiber (reconciliation with its callbacks and commits, auto-commit, the poll-interval check).
        #
        # States (`state`): :unjoined -> :joining (first heartbeat sent) -> :stable (the broker answered) <->
        # :rebalancing (reconciling a new assignment: callbacks, commit, offsets). :failed after a fatal error,
        # :closed once the member is shut down; `closed?` is true from the moment `close` starts.
        #
        # Fencing (FENCED_MEMBER_EPOCH, UNKNOWN_MEMBER_ID, or no answer for session_timeout): the membership is lost.
        # The partitions stop at once, `on_lost` runs, and the member joins again with epoch 0.
        class ConsumerProtocolMember
          HEARTBEAT = Protocol::Messages::ConsumerGroupHeartbeatRequest
          JOIN_EPOCH = 0
          LEAVE_EPOCH = -1
          STATIC_LEAVE_EPOCH = -2
          DEFAULT_REASONS = {unsubscribe: "the consumer unsubscribed", close: "the consumer is closing"}.freeze
          COMMIT_STATES = %i[stable rebalancing].freeze
          MIN_INTERVAL = 0.001
          REGEX_VERSION = 1 # ConsumerGroupHeartbeat v1 adds SubscribedTopicRegex
          ZERO_UUID = ("\x00".b * 16).freeze

          TRANSITIONS = {
            unjoined: %i[joining failed closed],
            joining: %i[stable rebalancing joining unjoined failed closed],
            stable: %i[rebalancing joining unjoined failed closed],
            rebalancing: %i[stable joining unjoined failed closed],
            failed: %i[unjoined closed],
            closed: []
          }.freeze

          class IllegalTransition < StateError; end

          # Unwinds the member fiber when `close` ran inside one of its callbacks.
          class Closing < Exception; end # rubocop:disable Lint/InheritException
          private_constant :Closing

          # The outer deadline of close/unsubscribe (close_timeout).
          class CallbackTimeout < StandardError; end
          private_constant :CallbackTimeout

          # The timer of ONE callback (rebalance_timeout).
          class CallbackDeadline < StandardError; end
          private_constant :CallbackDeadline

          attr_reader :state, :member_id, :settings, :mode, :joins

          def initialize(fetcher:, cluster:, coordinator:, committer:, settings:, group:, parent:, on_abandon: nil)
            @fetcher = fetcher
            @cluster = cluster
            @coordinator = coordinator
            @committer = committer
            @settings = settings
            @backoff = Retry::Backoff.from(settings)
            @group = group
            @parent = parent
            @on_abandon = on_abandon
            @clock = settings.clock
            @logger = settings.logger
            @mode = :none
            @state = :unjoined
            @member_id = ""
            @epoch = -1
            @interval = group.heartbeat_interval
            @names = nil
            @patterns = [].freeze
            @raw_patterns = [].freeze # the patterns as the application gave them (the broker gets a translation of these)
            @topics = nil # the concrete subscription (names plus the matches of the patterns)
            @sent_topics = nil # what the broker knows
            @server_regex = nil # the RE2/J regex the broker resolves (nil: the member resolves the patterns itself)
            @sent_regex = nil
            @regex_refused = false # the broker answered INVALID_REGULAR_EXPRESSION: resolve on the client
            @instrumenter = settings.runtime.instrumenter if settings.respond_to?(:runtime)
            @rejoin_reason = :initial # what the next assignment is the answer to (:initial, :rebalance, :lost)
            @rebalance_started = nil
            @callbacks = {}
            @owned = [] # the partitions the application holds (what the broker is told)
            @owned_rev = 0
            @acked_rev = 0
            @topic_ids = {} # {topic name => 16-byte id}, learned from the target assignments
            @target = nil # the last target assignment as [[topic_id, [partitions]], ...]
            @target_rev = 0
            @applied_rev = 0
            @lost = false
            @leaving = false
            @idle = false
            @resolve_needed = false
            @closing = false
            @in_callback = false
            @last_poll_at = @clock.call
            @last_success = nil
            @next_commit_at = nil
            @next_check_at = nil
            @wakeup = Wakeup.new
            @hb_wakeup = Wakeup.new
            @task = nil
            @hb_task = nil
            @joins = 0
            @heartbeats = 0
          end

          def generation = @epoch
          def leader? = false
          def protocol_name = nil
          def closed? = @closing
          attr_reader :heartbeats

          # ---- API for the Consumer facade (any fiber) ----

          def subscribe(names, patterns, callbacks)
            raise StateError, "the consumer is closed" if @closing
            raw = patterns.dup.freeze
            patterns = patterns.map {|pattern| anchored(pattern)}.freeze
            changed = @names != names || @patterns != patterns
            @names = names
            @patterns = patterns
            @raw_patterns = raw
            @regex_refused = false if changed
            @server_regex = nil if patterns.empty? # (a regex the broker still holds is cleared by the next heartbeat)
            @topics = names if changed || @topics.nil?
            @resolve_needed = true if changed # the next heartbeat resolves the patterns before it sends the names
            @callbacks = callbacks
            @mode = :subscribed
            @last_poll_at = @clock.call
            @idle = false
            start
            wake_all
          end

          def manual!
            @mode = :manual
            @next_commit_at = nil
            start
            wake_all
          end

          def start
            return if @task
            @task = @parent.async(transient: true, annotation: "kafka group #{@group.group_id}") {run}
            @hb_task = @parent.async(transient: true, annotation: "kafka heartbeat #{@group.group_id}") {heartbeat_loop}
          end

          def polled!
            @last_poll_at = @clock.call
            return unless @idle
            @idle = false
            wake_all
          end

          def wake = @wakeup.set

          def identity = Identity.new(member_id: @member_id, generation: @epoch, instance_id: @group.group_instance_id)

          def commit_identity
            return ANONYMOUS if @mode != :subscribed
            return identity if !@lost && COMMIT_STATES.include?(@state) && @epoch.positive?
            raise CommitFailedError.new(
              "cannot commit for group #{@group.group_id.inspect}: the member is #{describe_state} " \
              "(#{@state}); offsets can only be committed while the member holds an assignment",
              group_id: @group.group_id, member_id: @member_id, generation: @epoch
            )
          end

          # The committer was told the identity it used is not valid.
          def membership_error(code, identity)
            return unless @mode == :subscribed && identity.member_id == @member_id && identity.generation == @epoch
            case code
            when Codes::FENCED_INSTANCE_ID, Codes::UNRELEASED_INSTANCE_ID then fail!(Errors.exception_for(code, fence_context))
            when Codes::FENCED_MEMBER_EPOCH, Codes::UNKNOWN_MEMBER_ID then lost!(code)
            end # STALE_MEMBER_EPOCH: the next heartbeat brings the current epoch
          end

          def lost!(reason)
            return if @closing || @lost
            @logger.warn(self, "group #{@group.group_id.inspect}: membership lost (#{reason}); rejoining")
            mark_lost
          end

          def fatal!(error) = fail!(error)

          def orphaned!
            return if @closing
            @logger.warn(self, "group #{@group.group_id.inspect}: the task that created the consumer ended without " \
              "closing it; abandoning the membership (the broker evicts it after its session timeout)")
            @closing = true
            transition!(:closed)
            stop_fibers
            @on_abandon&.call
          end

          def unsubscribe(reason: nil)
            if @in_callback || (@task && @task.equal?(Async::Task.current?))
              raise StateError, "unsubscribe cannot be called from a rebalance callback"
            end
            return if @mode == :none || @closing
            mode = @mode
            stop_fibers(forget_task: true)
            begin
              Async::Task.current.with_timeout(@group.close_timeout, CallbackTimeout) do
                joined = joined?(mode)
                give_up_assignment(callback: (closing_callback if mode == :subscribed && joined && @state != :rebalancing),
                  commit: joined && @group.enable_auto_commit, check_closing: false)
                leave_group(reason || DEFAULT_REASONS[:unsubscribe], closing: true) if mode == :subscribed
              end
            rescue CallbackTimeout
              @logger.warn(self, "unsubscribing from group #{@group.group_id.inspect} took longer than close_timeout")
            ensure
              reset_identity
              @mode = :none
              transition!(:unjoined)
              @topics = nil
              @names = nil
              @patterns = [].freeze
              @callbacks = {}
              @idle = false
              @next_commit_at = nil
              @next_check_at = nil
            end
          end

          def close(commit:, deadline: nil, reason: nil)
            return if @closing
            @closing = true
            return unless Async::Task.current?
            wake_all
            stop_fibers
            final_steps(commit, deadline, reason)
          ensure
            transition!(:closed) if @closing && @state != :failed
          end

          def abandon!
            return if @closing
            @closing = true
            transition!(:closed) unless @state == :failed
            wake_all
            stop_fibers
          end

          def describe_state
            case @state
            when :unjoined then "not in the group yet"
            when :joining then "joining the group"
            when :failed then "failed"
            else "in the group"
            end
          end
          private :describe_state

          private

          def wake_all
            @wakeup.set
            @hb_wakeup.set
          end

          # ---- the heartbeat fiber ----

          def heartbeat_loop
            until @closing || @state == :failed
              if @mode != :subscribed || @idle || @lost || @leaving
                @hb_wakeup.wait
                next
              end
              pause = beat
              @hb_wakeup.wait(pause) unless @closing || @state == :failed
            end
          rescue StandardError => e
            fail!(e)
          end

          # One ConsumerGroupHeartbeat; returns the seconds to wait before the next one.
          def beat
            transition!(:joining) if @epoch.negative? && @state != :joining
            now = Runtime::CLOCK.call
            @last_success ||= now
            if now - @last_success >= @group.session_timeout
              lost!(:session_timeout)
              return 0
            end
            joining = @epoch.negative?
            @rebalance_started ||= @clock.call if @instrumenter && joining
            @coordinator.ensure!(attempts: 1, deadline: [@group.session_timeout - (now - @last_success), 0.001].max)
            unless @patterns.empty?
              version = @coordinator.version_for(HEARTBEAT, budget: [@settings.request_timeout, @group.session_timeout].min)
              if joining || @resolve_needed || (@server_regex && version < REGEX_VERSION)
                choose_pattern_mode(version) # a failed refresh fails this beat (retried), never sends a half-resolved subscription
                @resolve_needed = false
              end
            end
            request, sent = heartbeat_request
            left = @group.session_timeout - (Runtime::CLOCK.call - @last_success)
            response = @coordinator.request(request, timeout: [@settings.request_timeout, @group.session_timeout].min,
              budget: [left, 0.001].max)
            @heartbeats += 1
            @beat_failures = 0
            answered(response, sent)
          rescue UnsupportedVersionError => e
            fail!(unsupported_error(e.message))
            0
          rescue Error => e
            raise unless e.transient?
            @logger.debug(self, "heartbeat of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
            failed_beat
          end

          def failed_beat
            @beat_failures = (@beat_failures || 0) + 1
            [@backoff.delay(@beat_failures), [@group.session_timeout - (Runtime::CLOCK.call - (@last_success || Runtime::CLOCK.call)), 0].max].min
          end

          # Decides who resolves the patterns for the coming heartbeats: the broker (it gets a regex, ConsumerGroupHeartbeat
          # v1) or this member (it sends the matching names). The reason for the second goes to the log.
          def choose_pattern_mode(version)
            regex, reason = server_regex_for(version)
            if regex
              @logger.debug(self, "group #{@group.group_id.inspect}: the broker resolves the subscription regex #{regex.inspect}") if regex != @server_regex
              @regex_note = nil
              @server_regex = regex
              @topics = @names
            else
              if reason != @regex_note
                @regex_note = reason
                @logger.public_send(version < REGEX_VERSION ? :info : :warn, self,
                  "group #{@group.group_id.inspect}: resolving the subscription pattern(s) on the client, not on the " \
                  "broker: #{reason}")
              end
              @server_regex = nil
              @sent_regex = nil if version < REGEX_VERSION # (a v0 request cannot carry the field, not even to clear it)
              @topics = resolve_topics
            end
          end

          # [regex, nil] or [nil, reason].
          def server_regex_for(version)
            return [nil, "the broker answered INVALID_REGULAR_EXPRESSION for the translated regex"] if @regex_refused
            if version < REGEX_VERSION
              return [nil, "the coordinator speaks ConsumerGroupHeartbeat v#{version} (the regex field needs v#{REGEX_VERSION})"]
            end
            Re2Pattern.translate(@raw_patterns)
          end

          # What the next heartbeat carries: the first one after a (re)join everything, later only what changed.
          # Returns the request and what it stood for (to tell, on success, what the broker now knows).
          def heartbeat_request
            joining = @epoch.negative?
            @member_id = SecureRandom.urlsafe_base64(16) if @member_id.empty?
            topics = @topics
            send_topics = joining || topics != @sent_topics
            send_owned = joining || @acked_rev != @owned_rev
            send_regex = joining ? !@server_regex.nil? : @server_regex != @sent_regex
            request = HEARTBEAT.new(group_id: @group.group_id, member_id: @member_id,
              member_epoch: joining ? JOIN_EPOCH : @epoch, instance_id: @group.group_instance_id,
              rack_id: joining ? @settings.client_rack : nil,
              rebalance_timeout_ms: joining ? ms(@group.rebalance_timeout) : -1,
              subscribed_topic_names: send_topics ? topics : nil,
              subscribed_topic_regex: send_regex ? (@server_regex || "") : nil,
              server_assignor: joining ? @group.remote_assignor : nil,
              topic_partitions: send_owned ? owned_topic_partitions : nil)
            [request, {topics: send_topics ? topics : nil, owned_rev: send_owned ? @owned_rev : nil, joining: joining,
              regex: send_regex ? [@server_regex] : nil}]
          end

          def owned_topic_partitions
            @owned.group_by(&:topic).filter_map do |name, tps|
              id = @topic_ids[name] or next
              HEARTBEAT::TopicPartitions.new(topic_id: id, partitions: tps.map(&:partition).sort)
            end
          end

          # Handles the broker's answer; returns the seconds to wait before the next heartbeat.
          def answered(response, sent)
            return @interval if @lost || @leaving || @closing # an answer for an identity that is gone
            code = response.error_code
            case code
            when 0
              adopt(response, sent)
              @interval
            when *Codes::COORDINATOR_TROUBLE
              @coordinator.error_seen(code)
              failed_beat
            when Codes::STALE_MEMBER_EPOCH
              failed_beat
            when Codes::FENCED_MEMBER_EPOCH, Codes::UNKNOWN_MEMBER_ID
              return failed_beat if sent[:joining] # a join the broker refuses is not a loss: wait, then ask again
              lost!(Errors.for_code(code).name)
              0
            when Codes::FENCED_INSTANCE_ID, Codes::UNRELEASED_INSTANCE_ID
              fail!(Errors.exception_for(code, fence_context))
              0
            when Codes::UNSUPPORTED_VERSION
              fail!(unsupported_error("the broker answered UNSUPPORTED_VERSION"))
              0
            when Codes::INVALID_REGULAR_EXPRESSION
              if @server_regex && !@regex_refused
                @logger.warn(self, "group #{@group.group_id.inspect}: the broker refused the subscription regex " \
                  "#{@server_regex.inspect} (#{response.error_message}); resolving the pattern(s) on the client instead")
                @regex_refused = true
                @resolve_needed = true
                0
              else
                fail!(Errors.exception_for(code, "ConsumerGroupHeartbeat of group #{@group.group_id.inspect}: #{response.error_message}"))
                0
              end
            when Codes::UNSUPPORTED_ASSIGNOR
              fail!(Errors.exception_for(code, "ConsumerGroupHeartbeat of group #{@group.group_id.inspect}: the broker " \
                "does not know the assignor #{@group.remote_assignor.inspect} (group_remote_assignor)"))
              0
            else
              detail = response.error_message ? ": #{response.error_message}" : ""
              fail!(Errors.exception_for(code, "ConsumerGroupHeartbeat of group #{@group.group_id.inspect}#{detail}"))
              0
            end
          end

          def adopt(response, sent)
            @last_success = Runtime::CLOCK.call
            @member_id = response.member_id if response.member_id && !response.member_id.empty?
            @epoch = response.member_epoch
            @joins += 1 if sent[:joining]
            interval = response.heartbeat_interval_ms.to_f / 1000
            @interval = [interval, MIN_INTERVAL].max if response.heartbeat_interval_ms.positive?
            @sent_topics = sent[:topics] if sent[:topics]
            @sent_regex = sent[:regex].first if sent[:regex]
            @acked_rev = sent[:owned_rev] if sent[:owned_rev]
            assignment = response.assignment
            if assignment
              @target = assignment.topic_partitions.map {|t| [t.topic_id, t.partitions]}
              @target_rev += 1
            end
            transition!(:stable) if @state == :joining
            @wakeup.set if assignment
          end

          def unsupported_error(detail)
            ConfigError.new("group #{@group.group_id.inspect}: the broker does not support the next-generation consumer " \
              "group protocol (KIP-848; ConsumerGroupHeartbeat): #{detail}. It needs Kafka 4.0+ with " \
              "group.coordinator.rebalance.protocols including \"consumer\"; use group_protocol: :classic otherwise")
          end

          # ---- the member fiber ----

          def run
            until @closing || @state == :failed
              case @mode
              when :subscribed
                @idle ? @wakeup.wait : tick
              when :manual
                manual_tick
              else
                @wakeup.wait
              end
            end
          rescue Closing
            nil
          rescue StandardError => e
            fail!(e)
          end

          def tick
            if @lost
              handle_lost
            elsif @target_rev != @applied_rev
              reconcile
            else
              housekeeping
            end
          end

          def housekeeping
            now = @clock.call
            @next_commit_at ||= now + @group.auto_commit_interval
            @next_check_at ||= now + @group.metadata_check_interval
            if @group.max_poll_interval && now - @last_poll_at >= @group.max_poll_interval
              return leave_idle
            end
            auto_commit(now) if @epoch.positive?
            check_topics(now)
            return if @lost || @closing || @target_rev != @applied_rev
            @wakeup.wait(wait_time)
          end

          def manual_tick
            now = @clock.call
            @next_commit_at ||= now + @group.auto_commit_interval
            auto_commit(now)
            @wakeup.wait(@group.enable_auto_commit ? [@next_commit_at - @clock.call, 0].max : nil)
          end

          def wait_time
            now = @clock.call
            due = [@next_check_at]
            due << @next_commit_at if @group.enable_auto_commit
            due << @last_poll_at + @group.max_poll_interval if @group.max_poll_interval
            [due.compact.min - now, 0].max
          end

          def auto_commit(now)
            return unless @group.enable_auto_commit && now >= @next_commit_at
            @next_commit_at = now + @group.auto_commit_interval
            safe_commit("auto-commit")
          end

          # Topics matching a pattern come and go: the member sends the new names (the broker does not know patterns
          # here; see the docs). Explicit names need no check.
          def check_topics(now)
            return if now < @next_check_at
            @next_check_at = now + @group.metadata_check_interval
            return if @patterns.empty? || @topics.nil? || @server_regex
            fresh = resolve_topics_safely
            return if fresh == @topics
            @logger.info(self, "group #{@group.group_id.inspect}: topics matching the subscription pattern changed")
            @topics = fresh
            @hb_wakeup.set
          end

          def anchored(pattern)
            tail = (pattern.options & Regexp::EXTENDED).zero? ? "" : "\n"
            Regexp.new("\\A(?:#{pattern.source}#{tail})\\z", pattern.options)
          end

          # The explicit names plus the topics of the cluster that match a pattern (internal topics and topics with
          # errors never match). Sorted.
          def resolve_topics
            return @names if @patterns.empty?
            snapshot = @cluster.refresh_metadata!(force: true)
            matched = snapshot.topics.values.filter_map do |info|
              next if info.is_internal || !info.error_code.zero?
              info.name if @patterns.any? {|pattern| pattern.match?(info.name)}
            end
            (@names + matched).uniq.sort.freeze
          end

          # A failed refresh keeps the subscription of the moment.
          def resolve_topics_safely
            resolve_topics
          rescue ConnectionError, NoBrokerAvailableError, KafkaError, ClosedError => e
            @logger.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
            @topics
          end

          def leave_idle
            @logger.warn(self, "group #{@group.group_id.inspect}: poll was not called for #{@group.max_poll_interval}s " \
              "(max_poll_interval); leaving the group, it is rejoined by the next poll")
            transition!(:rebalancing)
            give_up_assignment(callback: :on_revoked, commit: @group.enable_auto_commit)
            leave_group("poll interval exceeded", closing: false)
            reset_identity
            transition!(:unjoined)
            @idle = true
          end

          # ---- reconciliation ----

          # The assignment the broker sent becomes the owned one: revoke what is no longer wanted (callback, commit),
          # add the rest (committed offsets, callback), then tell the broker with the next heartbeat.
          def reconcile
            revision = @target_rev
            target = resolve_target(@target)
            if target.nil?
              @wakeup.wait(@backoff.delay(1)) # the topic ids are not in the metadata yet; a newer target replaces this one
              return
            end
            @applied_rev = revision
            current = @fetcher.positions.assignment
            revoked = current - target
            added = target - current
            reason = @rejoin_reason
            instrumented = @instrumenter && (reason || !revoked.empty? || !added.empty?) # (an unchanged target is no rebalance)
            @rebalance_started ||= @clock.call if instrumented
            transition!(:rebalancing)
            unless revoked.empty?
              give_up_assignment(callback: :on_revoked, commit: @group.enable_auto_commit, partitions: revoked)
              return if @lost
            end
            instrument_rebalance(:revoked, reason || :rebalance, revoked: revoked.size) if instrumented && reason != :lost # (handle_lost sent it)
            retained = current - revoked
            install(retained, added) unless added.empty?
            return if @lost
            publish_owned(target)
            transition!(:stable) unless @state == :failed
            @rejoin_reason = nil
            return unless instrumented
            instrument_rebalance(:assigned, reason || :rebalance, assigned: target.size)
            @rebalance_started = nil
          end

          # `consumer.rebalance`, as the classic member sends it: at the end of each phase, `duration` is the time since
          # the rebalance began. `cooperative` is always true here (the protocol is incremental); `leader` is false (the
          # broker assigns); `assigned` is the number of partitions owned after the phase, like the classic cooperative one.
          def instrument_rebalance(phase, reason, revoked: 0, assigned: 0, generation: @epoch)
            @instrumenter.call(Instrumentation::Events::CONSUMER_REBALANCE, {
              group_id: @group.group_id, phase: phase, reason: reason, generation: generation, member_id: @member_id,
              leader: false, cooperative: true, revoked: revoked, assigned: assigned,
              duration: @clock.call - (@rebalance_started || @clock.call)
            })
          end

          def install(retained, added)
            committed = fetch_committed(added)
            return if committed.nil? || @lost
            known = committed.compact
            @committer.seed(added, known)
            @fetcher.assign(retained + added, known, hold: true)
            return if @lost
            now = @clock.call
            @next_commit_at = now + @group.auto_commit_interval
            invoke_callback(:on_assigned, added)
            @fetcher.release(added) unless @lost # lost during on_assigned: stay held, on_lost follows
          end

          def publish_owned(target)
            @owned = target
            @owned_rev += 1
            @hb_wakeup.set
          end

          # The committed offsets of `tps`, retried while the failure is transient (the epoch changed under the request,
          # the coordinator moved). nil when the membership was lost meanwhile.
          def fetch_committed(tps)
            classify = lambda do |error, _failures|
              next :raise unless error.is_a?(Error)
              check_closing!
              error.transient? || (error.is_a?(KafkaError) && error.code == Codes::STALE_MEMBER_EPOCH) ? :retry : :raise
            end
            Retry.until_deadline(nil, backoff: @backoff, classify: classify) do
              check_closing!
              next nil if @lost
              @committer.fetch(tps)
            end
          rescue KafkaError => e
            raise unless [Codes::FENCED_MEMBER_EPOCH, Codes::UNKNOWN_MEMBER_ID].include?(e.code)
            lost!(Errors.for_code(e.code).name)
            nil
          end

          # [[topic_id, [partitions]], ...] -> [TopicPartition]; nil when a topic id is not known (yet).
          def resolve_target(raw)
            names = topic_names
            if raw.any? {|id, _| !names.key?(id)}
              snapshot = begin
                @cluster.refresh_metadata!(force: true)
              rescue ConnectionError, NoBrokerAvailableError, KafkaError => e
                @logger.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
                nil
              end
              names = topic_names(snapshot) if snapshot
            end
            return nil if raw.any? {|id, _| !names.key?(id)}
            raw.flat_map do |id, partitions|
              name = names.fetch(id)
              @topic_ids[name] = id
              partitions.map {|partition| TopicPartition.new(name, partition)}
            end.uniq
          end

          def topic_names(snapshot = @cluster.cached_metadata)
            return {} unless snapshot
            snapshot.topics.each_value.with_object({}) do |info, acc|
              acc[info.topic_id] = info.name unless info.topic_id.nil? || info.topic_id == ZERO_UUID
            end
          end

          # ---- lost membership ----

          # Take effect NOW, even while the member fiber is busy: the old epoch can no longer commit and the
          # partitions deliver nothing more. The member fiber then runs on_lost and the heartbeat fiber rejoins.
          def mark_lost
            @lost = true
            partitions = @fetcher.positions.assignment
            @fetcher.hold(partitions) unless partitions.empty?
            @wakeup.set
          end

          def handle_lost
            partitions = @fetcher.positions.assignment
            transition!(:rebalancing)
            @rebalance_started = @clock.call if @instrumenter
            held_epoch = @epoch
            unless partitions.empty?
              @fetcher.hold(partitions)
              invoke_callback(:on_lost, partitions)
              @fetcher.revoke(partitions)
              @committer.forget(partitions)
            end
            keep_id = @member_id
            reset_identity
            @member_id = keep_id # the broker may still know it: the rejoin with epoch 0 says the old one is dead
            @rejoin_reason = :lost
            instrument_rebalance(:revoked, :lost, revoked: partitions.size, generation: held_epoch) if @instrumenter
            transition!(:joining)
            @hb_wakeup.set
          end

          # ---- giving up, committing ----

          # Stops fetching `partitions` (default: all assigned), runs `callback`, commits what was delivered and, with
          # `release`, drops them from the fetcher and the committer (a closing member keeps them: the fetcher closes next).
          def give_up_assignment(callback:, commit:, release: true, check_closing: true, partitions: nil)
            partitions ||= @fetcher.positions.assignment
            return if partitions.empty?
            @fetcher.hold(partitions) if release || callback
            invoke_callback(callback, partitions, check_closing: check_closing) if callback
            safe_commit(release ? "commit before the rebalance" : "commit while closing") if commit && !@lost
            return unless release
            @fetcher.revoke(partitions)
            @committer.forget(partitions)
          end

          def safe_commit(context)
            offsets = @committer.changed(@fetcher.committable_positions)
            return if offsets.empty?
            @committer.commit(offsets)
          rescue CommitFailedError => e
            @logger.warn(self, "#{context} of group #{@group.group_id.inspect} failed: #{e.message}")
          rescue Error => e
            @logger.warn(self, "#{context} of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          def closing_callback = @lost ? :on_lost : :on_revoked

          def joined?(mode = @mode) = mode == :manual || (COMMIT_STATES.include?(@state) && @epoch.positive?)

          def reset_identity
            @lost = false
            @leaving = false
            @member_id = ""
            @epoch = -1
            @owned = []
            @owned_rev = 0
            @acked_rev = 0
            @topic_ids = {}
            @target = nil
            @target_rev = 0
            @applied_rev = 0
            @sent_topics = nil
            @sent_regex = nil
            @rejoin_reason = :initial
            @last_success = nil
            @beat_failures = 0
            @interval = @group.heartbeat_interval
          end

          # ---- callbacks ----

          def invoke_callback(name, partitions, check_closing: true)
            callback = @callbacks[name] or return
            @in_callback = true
            begin
              Async::Task.current.with_timeout(@group.rebalance_timeout, CallbackDeadline) {callback.call(partitions.dup)}
            rescue CallbackDeadline
              @logger.warn(self, "#{name} callback of group #{@group.group_id.inspect} took longer than " \
                "rebalance_timeout (#{@group.rebalance_timeout}s); continuing without it")
            rescue CallbackTimeout
              raise
            rescue StandardError => e
              @logger.warn(self, "#{name} callback of group #{@group.group_id.inspect} raised #{e.class}: #{e.message}", e)
            ensure
              @in_callback = false
            end
            check_closing! if check_closing
          end

          def check_closing!
            raise Closing if @closing
          end

          def transition!(to)
            return if to == @state
            unless TRANSITIONS.fetch(@state).include?(to)
              raise IllegalTransition, "group #{@group.group_id.inspect}: the member cannot move from #{@state} to #{to}"
            end
            @state = to
          end

          def stop_fibers(forget_task: false)
            task = @task
            hb = @hb_task
            if forget_task
              @task = nil
              @hb_task = nil
            end
            current = Async::Task.current?
            hb.stop if hb && !hb.equal?(current)
            task.stop if task && !task.equal?(current)
          end

          # ---- leaving, closing, failing ----

          # A heartbeat with epoch -1 (-2 for a static member: it keeps its place until the session expires, so a
          # restart, or the next poll after an idle spell, gets its partitions back under a new member id).
          # `reason` only goes to the log: this request has no such field.
          def leave_group(reason, closing: false)
            return if @epoch.negative? || @member_id.empty?
            static = @group.static?
            return if !static && closing && !@group.leave_on_close
            @leaving = true
            @coordinator.ensure!(attempts: 2)
            request = HEARTBEAT.new(group_id: @group.group_id, member_id: @member_id,
              member_epoch: static ? STATIC_LEAVE_EPOCH : LEAVE_EPOCH, instance_id: @group.group_instance_id,
              rebalance_timeout_ms: -1)
            response = @coordinator.request(request, timeout: @settings.request_timeout)
            code = response.error_code
            ignorable = [Codes::UNKNOWN_MEMBER_ID, Codes::FENCED_MEMBER_EPOCH, Codes::GROUP_ID_NOT_FOUND]
            if !code.zero? && !ignorable.include?(code)
              @logger.warn(self, "leaving group #{@group.group_id.inspect} (#{reason}) answered #{Errors.for_code(code).name}")
            end
          rescue ConnectionError, NoBrokerAvailableError, KafkaError => e
            @logger.warn(self, "leaving group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          def final_steps(commit, deadline = nil, reason = nil)
            return if @state == :failed
            commit = @group.enable_auto_commit if commit.nil?
            left = deadline ? deadline - @clock.call : @group.close_timeout
            raise CallbackTimeout if left <= 0
            Async::Task.current.with_timeout(left, CallbackTimeout) do
              if @mode == :subscribed
                joined = joined?
                callback = closing_callback if joined && !@in_callback && @state != :rebalancing
                give_up_assignment(callback: callback, commit: commit && joined, release: false, check_closing: false)
                leave_group(reason || DEFAULT_REASONS[:close], closing: true)
                reset_identity
              elsif commit
                give_up_assignment(callback: nil, commit: true, release: false)
              end
            end
          rescue CallbackTimeout
            @logger.warn(self, "closing group #{@group.group_id.inspect} took longer than close_timeout " \
              "(#{@group.close_timeout}s); giving up")
          end

          def fail!(error)
            return if @closing || @state == :failed
            transition!(:failed)
            @logger.warn(self, "group #{@group.group_id.inspect}: fatal #{error.class}: #{error.message}")
            @fetcher.fatal!(error, message: "consumer group #{@group.group_id.inspect} (member " \
              "#{@member_id.inspect}): #{error.message}")
            wake_all
          end

          def fence_context = Codes.fence_message(@group.group_id, @group.group_instance_id)

          def ms(seconds) = (seconds * 1000).round
        end
      end
    end
  end
end
