# frozen_string_literal: true

require "async"

require_relative "../../errors"
require_relative "../../retry"
require_relative "../../deadline"
require_relative "../../wakeup"
require_relative "../../instrumentation"
require_relative "../../protocol"
require_relative "../assignors"
require_relative "settings"
require_relative "coordinator"
require_relative "committer"
require_relative "heartbeat"
require_relative "topic_watch"

module Async
  module Kafka
    class Consumer
      module Group
        # Membership in one consumer group (the classic protocol, eager or cooperative rebalancing) and everything that has to
        # happen on a timer for the consumer: auto-commit, the poll-interval check, topic-change detection. All of
        # it runs in ONE fiber (`run`), never in the application's `poll`; only the heartbeat has a fiber of its
        # own (see Heartbeat), so a slow handler never delays either.
        #
        # States (`state`), with the moves TRANSITIONS allows (anything else raises IllegalTransition):
        # :unjoined -> :rebalancing (the previous assignment is being given up: callbacks, commit) -> :joining ->
        # :syncing -> :stable (a cooperative member goes :syncing -> :rebalancing -> :stable when its new assignment
        # revokes partitions, see finish_cooperative). :failed after a fatal error, :closed once the member is shut down. `closed?` is not
        # `state == :closed`: it is true from the moment `close` starts (a latch, @closing), while the state only
        # becomes :closed when close is over, so that commits from on_revoked still see the state they need.
        # The other instance variables are data, not states: @mode (what the application asked for), @idle (poll
        # was not called; the state is :unjoined meanwhile), @lost (the identity is no longer valid), @in_callback,
        # @rejoin_reason (the pending request to rejoin) and the partition counts at join time (see TopicWatch).
        #
        # A rebalance, whatever starts it (the heartbeat says REBALANCE_IN_PROGRESS, the member id or generation
        # is gone, a subscribed topic gained partitions, the subscription changed):
        #   1. stop fetching all assigned partitions (they are held; positions stay);
        #   2. on_revoked (or on_lost when the membership is gone), bounded by rebalance_timeout;
        #   3. commit the delivered positions synchronously (skipped when lost or nothing changed);
        #   4. JoinGroup; the leader computes the assignment and sends it with SyncGroup;
        #   5. fetch the committed offsets of the new partitions (auto_offset_reset applies to the others),
        #      assign them held, run on_assigned, start fetching.
        # The Fetcher is told with `assign`/`revoke`, so a poll in progress returns [] and records of revoked
        # partitions are never returned.
        #
        # Cooperative rebalancing (KIP-429, when every configured assignor is cooperative, see `cooperative?`): the
        # member keeps its partitions through the rebalance (steps 1 to 3 are skipped; they keep being fetched and are
        # sent as owned partitions), and after SyncGroup (`finish_cooperative`) it revokes only owned - assigned
        # (on_revoked, commit of those) and assigns only assigned - owned (on_assigned). If it revoked anything it
        # rejoins at once: the assignor left those partitions unassigned for the next rebalance to hand to their new
        # owner. A lost membership is handled as above (on_lost for everything).
        class Member
          JOIN = Protocol::Messages::JoinGroupRequest
          SYNC = Protocol::Messages::SyncGroupRequest
          LEAVE = Protocol::Messages::LeaveGroupRequest
          # Why the member leaves, when the caller gives no `reason:`. Only LeaveGroup v5+ carries it (older versions
          # send none). Leaving after a fatal error, an abandon or an orphaned owner sends no LeaveGroup at all.
          DEFAULT_REASONS = {unsubscribe: "the consumer unsubscribed", close: "the consumer is closing"}.freeze
          MAX_REASON_LENGTH = 255

          # A reason is free text for the broker's logs: keep it to one bounded string.
          def self.clamp_reason(reason)
            text = reason.to_s
            # Binary text is taken as UTF-8; any other encoding is converted (unmappable bytes become "?").
            text = if text.encoding == Encoding::BINARY
              text.dup.force_encoding(Encoding::UTF_8)
            else
              text.encode(Encoding::UTF_8, invalid: :replace, undef: :replace)
            end.scrub
            text.length > MAX_REASON_LENGTH ? "#{text[0, MAX_REASON_LENGTH - 3]}..." : text
          end
          PROTOCOL_TYPE = "consumer"
          STATIC_MEMBERSHIP_JOIN_VERSION = 5
          COMMIT_STATES = %i[stable rebalancing].freeze
          MIDWAY_STATES = %i[joining syncing].freeze

          # The allowed moves of `state`; staying in the same state is always allowed. :failed -> :unjoined is
          # `unsubscribe` forgetting the subscription; :failed -> :closed is an orphaned member.
          TRANSITIONS = {
            unjoined: %i[rebalancing failed closed],
            rebalancing: %i[joining stable unjoined failed closed],
            joining: %i[syncing unjoined failed closed],
            syncing: %i[joining stable rebalancing unjoined failed closed],
            stable: %i[rebalancing unjoined failed closed],
            failed: %i[unjoined closed],
            closed: []
          }.freeze

          # A move that TRANSITIONS does not allow: a bug in the member, never an application error.
          class IllegalTransition < StateError; end

          # Unwinds the member fiber when `close` ran inside one of its callbacks.
          class Closing < Exception; end # rubocop:disable Lint/InheritException
          private_constant :Closing

          # Start the join all over: `backoff` says whether to wait first.
          class Rejoin < StandardError
            attr_reader :backoff

            def initialize(message = "rejoin", backoff: false)
              @backoff = backoff
              super(message)
            end
          end
          private_constant :Rejoin

          # The outer deadline of close/unsubscribe (close_timeout).
          class CallbackTimeout < StandardError; end
          private_constant :CallbackTimeout

          # The timer of ONE callback (rebalance_timeout). Distinct from CallbackTimeout so that the rescue around a
          # callback never swallows the outer deadline that fires while the callback runs.
          class CallbackDeadline < StandardError; end
          private_constant :CallbackDeadline

          attr_reader :state, :generation, :member_id, :protocol_name, :settings, :mode

          def initialize(fetcher:, cluster:, coordinator:, committer:, settings:, group:, parent:, on_abandon: nil)
            @fetcher = fetcher
            @cluster = cluster
            @coordinator = coordinator
            @committer = committer
            @settings = settings
            @instrumenter = settings.runtime.instrumenter if settings.respond_to?(:runtime)
            @backoff = Retry::Backoff.from(settings)
            @group = group
            @parent = parent
            @on_abandon = on_abandon
            @clock = settings.clock
            @logger = settings.logger
            @mode = :none
            @state = :unjoined
            @member_id = ""
            @generation = -1
            @leader = false
            @protocol_name = nil
            @cooperative = nil
            @alive_at = nil # (real time) when the coordinator last answered this member
            @owned = []
            @owned_generation = -1
            @topics = nil
            @names = nil
            @patterns = [].freeze
            @callbacks = {}
            @rejoin_reason = nil
            @lost = false
            @idle = false
            @last_poll_at = @clock.call
            @wakeup = Wakeup.new
            @next_commit_at = nil
            @next_check_at = nil
            @topic_watch = TopicWatch.new(cluster: cluster, fetcher: fetcher, group: group, logger: @logger)
            @heartbeat = nil
            @closing = false
            @in_callback = false
            @joins = 0
            @heartbeats_total = 0
            @task = nil
          end

          def leader? = @leader
          def joins = @joins
          def closed? = @closing
          def heartbeats = @heartbeats_total + (@heartbeat&.beats || 0)

          # ---- API for the Consumer facade (any fiber) ----

          # Subscribes to `topics` (replacing an earlier subscription) and starts the membership.
          def subscribe(names, patterns, callbacks)
            raise StateError, "the consumer is closed" if @closing
            patterns = patterns.map {|pattern| anchored(pattern)}.freeze
            changed = @names != names || @patterns != patterns
            @names = names
            @patterns = patterns
            @topics = names if changed || @topics.nil? # patterns are resolved by each join; an unchanged subscription keeps them
            @callbacks = callbacks
            @mode = :subscribed
            @last_poll_at = @clock.call
            @idle = false
            request_rejoin(:subscription) if changed && @task
            start
            @wakeup.set
          end

          # Manual assignment with a group id: no membership, but auto-commit still has to tick.
          def manual!
            @mode = :manual
            @next_commit_at = nil
            start
            @wakeup.set
          end

          def start
            return if @task
            @task = @parent.async(transient: true, annotation: "kafka group #{@group.group_id}") {run}
          end

          # The application called poll: resets the poll-interval clock and ends an idle spell.
          def polled!
            @last_poll_at = @clock.call
            return unless @idle
            @idle = false
            request_rejoin(:initial)
          end

          # Lets the member fiber re-evaluate its deadlines (a test that moved an injected clock).
          def wake = @wakeup.set

          def identity = Identity.new(member_id: @member_id, generation: @generation, instance_id: @group.group_instance_id)

          # The identity commits are made under, or CommitFailedError when this member cannot commit now.
          def commit_identity
            return ANONYMOUS if @mode != :subscribed
            if !@lost && (COMMIT_STATES.include?(@state) || (@state == :joining && cooperative?)) && @generation >= 0
              return identity
            end
            raise CommitFailedError.new(
              "cannot commit for group #{@group.group_id.inspect}: the member is #{describe_state} " \
              "(#{@state}); offsets can only be committed while the member holds an assignment",
              group_id: @group.group_id, member_id: @member_id, generation: @generation
            )
          end

          # The committer was told its identity is no longer valid.
          def membership_error(code, identity)
            return unless @mode == :subscribed && identity.member_id == @member_id && identity.generation == @generation
            case code
            when Codes::FENCED_INSTANCE_ID then fail!(Errors.exception_for(code, fence_context))
            when Codes::REBALANCE_IN_PROGRESS then request_rejoin(:rebalance)
            else request_rejoin(:lost)
            end
          end

          # Heartbeat handler.
          def rebalance! = request_rejoin(:rebalance)

          def lost!(reason)
            @logger.warn(self, "group #{@group.group_id.inspect}: membership lost (#{reason}); rejoining")
            request_rejoin(:lost)
          end

          def fatal!(error) = fail!(error)

          # The task that created the consumer is gone (see OwnerWatch): drop everything without LeaveGroup or a
          # commit, so the broker's session timeout evicts the member like any dead process.
          def orphaned!
            return if @closing
            @logger.warn(self, "group #{@group.group_id.inspect}: the task that created the consumer ended without " \
              "closing it; abandoning the membership (the broker evicts it after session_timeout)")
            @closing = true
            transition!(:closed)
            stop_fibers
            @on_abandon&.call
          end

          # Leaves the group (see Consumer#unsubscribe) and forgets the subscription; the member can be used again.
          # `reason` replaces the default text of the LeaveGroup reason (v5+ only).
          def unsubscribe(reason: nil)
            if @in_callback || (@task && @task.equal?(Async::Task.current?))
              raise StateError, "unsubscribe cannot be called from a rebalance callback"
            end
            return if @mode == :none || @closing
            mode = @mode
            stop_fibers(drop_connection: true, forget_task: true)
            begin
              Async::Task.current.with_timeout(@group.close_timeout, CallbackTimeout) do
                joined = joined?(mode)
                give_up_assignment(callback: (closing_callback if mode == :subscribed && joined && @state != :rebalancing),
                  commit: joined && @group.enable_auto_commit, check_closing: false)
                leave_group(reason || DEFAULT_REASONS[:unsubscribe], closing: true) if mode == :subscribed && !@member_id.empty?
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
              @rejoin_reason = nil
              @idle = false
              @topic_watch.clear
              @next_commit_at = nil
              @next_check_at = nil
            end
          end

          # Stops the member: callbacks, commit and LeaveGroup (bounded by close_timeout, or by `deadline`, a
          # reading of the settings clock, when the caller already spent part of it), then its fibers.
          # Idempotent; callable from any fiber, including from inside a callback.
          def close(commit:, deadline: nil, reason: nil)
            return if @closing
            @closing = true
            return unless Async::Task.current?
            @wakeup.set
            stop_fibers(drop_connection: true)
            final_steps(commit, deadline, reason)
          ensure
            transition!(:closed) if @closing && @state != :failed
          end

          # Stops the member's fibers at once, without callbacks, commit or LeaveGroup (the broker evicts it after
          # session_timeout). The fallback of Consumer#close for when the graceful `close` did not run or did not
          # finish, e.g. because the closing task was cancelled while it waited for asynchronous commits.
          # Idempotent, and a no-op once `close` has started: it stops the fibers before anything that can block.
          def abandon!
            return if @closing
            @closing = true
            transition!(:closed) unless @state == :failed
            @wakeup.set
            stop_fibers
          end

          def describe_state
            case @state
            when :unjoined then "not in the group yet"
            when :joining, :syncing then "joining the group"
            when :failed then "failed"
            else "in the group"
            end
          end
          private :describe_state

          private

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
            if @state != :stable || @rejoin_reason
              rebalance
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
            auto_commit(now)
            check_topics(now)
            return if @rejoin_reason || @closing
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

          # A subscribed topic that gained partitions (or appeared) needs a new assignment.
          def check_topics(now)
            return if now < @next_check_at
            @next_check_at = now + @group.metadata_check_interval
            if pattern_changed?
              @logger.info(self, "group #{@group.group_id.inspect}: topics matching the subscription pattern changed; rejoining")
              return request_rejoin(:metadata)
            end
            return unless @topic_watch.known? && @topic_watch.changed?
            @logger.info(self, "group #{@group.group_id.inspect}: partition counts of #{@topic_watch.topics.join(", ")} " \
              "changed; rejoining")
            request_rejoin(:metadata)
          end

          # A copy that must match the whole topic name, like Java's Pattern#matches. (With the x flag a trailing
          # comment in the source would swallow the closing group, hence the newline.)
          def anchored(pattern)
            tail = (pattern.options & Regexp::EXTENDED).zero? ? "" : "\n"
            Regexp.new("\\A(?:#{pattern.source}#{tail})\\z", pattern.options)
          end

          # The concrete subscription: the explicit names plus the topics of `snapshot` (all topics of the cluster when
          # nil: a forced refresh) that match a pattern. Internal topics and topics with errors never match. Sorted.
          def resolve_topics(snapshot = nil)
            return @names if @patterns.empty?
            snapshot ||= @cluster.refresh_metadata!(force: true)
            matched = snapshot.topics.values.filter_map do |info|
              next if info.is_internal || !info.error_code.zero?
              info.name if @patterns.any? {|pattern| pattern.match?(info.name)} # (anchored)
            end
            (@names + matched).uniq.sort.freeze
          end

          # Re-resolves the patterns against fresh metadata; true when the set of matching topics differs from the
          # subscription of the current generation. A failed refresh only skips the check.
          def pattern_changed?
            return false if @patterns.empty? || @topics.nil?
            resolve_topics != @topics
          rescue ConnectionError, NoBrokerAvailableError, KafkaError, ClosedError => e
            @logger.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
            false
          end

          def request_rejoin(reason)
            # :lost is the strongest reason and must not be hidden by a later :rebalance.
            @rejoin_reason = reason unless @rejoin_reason == :lost
            mark_lost if reason == :lost
            @wakeup.set
          end

          # The membership is gone: take effect NOW, even while the member fiber is busy (a slow commit, a callback).
          # The old identity can no longer commit, and the assigned partitions deliver nothing more; the fiber
          # then runs on_lost and rejoins.
          def mark_lost
            @lost = true
            partitions = @fetcher.positions.assignment
            @fetcher.hold(partitions) unless partitions.empty?
          end

          # The poll interval passed without a poll call: give the partitions up and leave; the next poll joins again.
          def leave_idle
            @logger.warn(self, "group #{@group.group_id.inspect}: poll was not called for #{@group.max_poll_interval}s " \
              "(max_poll_interval); leaving the group, it is rejoined by the next poll")
            transition!(:rebalancing)
            give_up_assignment(callback: :on_revoked, commit: @group.enable_auto_commit)
            stop_heartbeat
            leave_group("poll interval exceeded: no poll call for #{@group.max_poll_interval}s (max_poll_interval); " \
              "leaving the group, the next poll rejoins")
            reset_identity
            @topic_watch.clear
            @rejoin_reason = nil
            transition!(:unjoined)
            @idle = true
          end

          # ---- rebalance ----

          def rebalance
            reason = @rejoin_reason || :initial
            @rejoin_reason = nil
            transition!(:rebalancing)
            lost = reason == :lost
            instrumenter = @instrumenter
            @rebalance_started = instrumenter && @clock.call
            held = instrumenter ? @fetcher.positions.assignment.size : 0
            if cooperative? && !lost
              # incremental: the partitions stay (and keep being fetched) through the rebalance; only those of topics
              # that are no longer subscribed go now, the rest is decided by the new assignment (finish_cooperative)
              revoke_unsubscribed
            else
              give_up_assignment(callback: lost ? :on_lost : :on_revoked, commit: !lost && @group.enable_auto_commit)
              reset_identity if lost
            end
            instrument_rebalance(:revoked, reason, revoked: held - @fetcher.positions.assignment.size) if instrumenter
            join_and_sync
            instrument_rebalance(:assigned, reason, assigned: @owned.size) if instrumenter
          end

          # `consumer.rebalance` at the end of each phase: `duration` is the time since the rebalance began.
          def instrument_rebalance(phase, reason, revoked: 0, assigned: 0)
            @instrumenter.call(Instrumentation::Events::CONSUMER_REBALANCE, {
              group_id: @group.group_id, phase: phase, reason: reason, generation: @generation, member_id: @member_id,
              leader: @leader, cooperative: cooperative?, revoked: revoked, assigned: assigned,
              duration: @clock.call - @rebalance_started
            })
          end

          # Whether this member runs the cooperative protocol (KIP-429): every configured assignor does. As in Java, one
          # eager assignor in the list (say [range, cooperative-sticky], the first step of an upgrade) keeps the
          # member eager: the group may then choose the eager one, and a member that kept its partitions would own
          # them twice.
          def cooperative?
            return @cooperative unless @cooperative.nil?
            @cooperative = @group.assignors.all? {|a| Assignors.cooperative?(a)}
          end

          # Cooperative rejoin: gives up the partitions whose topic the subscription no longer covers.
          def revoke_unsubscribed
            stale = @fetcher.positions.assignment.reject do |tp|
              @names.include?(tp.topic) || @patterns.any? {|pattern| pattern.match?(tp.topic)}
            end
            return if stale.empty?
            give_up_partitions(stale, callback: :on_revoked, commit: @group.enable_auto_commit)
          end

          # Gives up some of the assigned partitions (cooperative rebalance): stops fetching them, runs `callback`
          # with them, commits their delivered positions and drops them from the fetcher and the committer. The
          # others are not touched.
          def give_up_partitions(partitions, callback:, commit:)
            @fetcher.hold(partitions)
            invoke_callback(callback, partitions) if callback
            safe_commit("commit before the rebalance", only: partitions) if commit
            @fetcher.revoke(partitions)
            @committer.forget(partitions)
          end

          # A cooperative member keeps its partitions through a rejoin, so it must notice when it can no longer hold
          # them: the broker no longer knows its id (UNKNOWN_MEMBER_ID), or a whole session_timeout passed without a
          # sign of life from the coordinator (the heartbeat is stopped while joining, so nobody else would tell: the
          # broker has expired the member and gave its partitions away). They are then reported as lost, and the member
          # joins as a new one. An eager member gave its partitions up before joining and has none here.
          def drop_assignment_if_membership_gone
            return unless cooperative?
            return if @fetcher.positions.assignment.empty?
            return unless @member_id.empty? || session_expired?
            give_up_assignment(callback: :on_lost, commit: false)
            reset_identity
          end

          # Real time (the broker's session is), like the heartbeat's own check.
          def session_expired?
            alive = [@alive_at, @heartbeat&.last_success].compact.max
            !alive.nil? && Runtime::CLOCK.call - alive >= @group.session_timeout
          end

          # Gives the assigned partitions up: stops fetching them, runs `callback` (:on_revoked, :on_lost or nil),
          # commits what was delivered (`commit`) and, with `release`, drops them from the fetcher and the committer
          # (a closing member keeps them: the fetcher closes next). `check_closing` ends the member fiber when the
          # callback closed the consumer.
          def give_up_assignment(callback:, commit:, release: true, check_closing: true)
            partitions = @fetcher.positions.assignment
            return if partitions.empty?
            @fetcher.hold(partitions) if release || callback
            invoke_callback(callback, partitions, check_closing: check_closing) if callback
            safe_commit(release ? "commit before the rebalance" : "commit while closing") if commit
            return unless release
            @fetcher.revoke(partitions)
            @committer.forget(partitions)
          end

          # Commits what was delivered and changed. A failure is only logged: `context` names the occasion.
          def safe_commit(context, only: nil)
            positions = @fetcher.committable_positions
            positions = positions.slice(*only) if only
            offsets = @committer.changed(positions)
            return if offsets.empty?
            @committer.commit(offsets)
          rescue CommitFailedError => e
            @logger.warn(self, "#{context} of group #{@group.group_id.inspect} failed: #{e.message}")
          rescue Error => e
            @logger.warn(self, "#{context} of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          # The callback that tells the application how its partitions end: :on_lost when the membership is gone.
          def closing_callback = membership_lost? ? :on_lost : :on_revoked

          # Whether the member holds an assignment it can commit under (a manual one always).
          def joined?(mode = @mode)
            return true if mode == :manual || (COMMIT_STATES.include?(@state) && @generation >= 0)
            # a cooperative member that is rejoining still holds its partitions
            cooperative? && MIDWAY_STATES.include?(@state) && !@fetcher.positions.assignment.empty?
          end

          def reset_identity
            @lost = false
            @member_id = ""
            @generation = -1
            @owned = []
            @owned_generation = -1
            @leader = false
          end

          # Joins and syncs until it works: no deadline of its own (the caller closes or cancels it). The backoff counts
          # every failed round, the quiet ones (a Rejoin without `backoff`) included, and the first two of those are
          # retried at once.
          def join_and_sync
            classify = lambda do |error, failures|
              case error
              when Rejoin then error.backoff || failures > 2 ? :retry : :retry_now
              when Error then error.transient? ? :retry : :raise
              else :raise
              end
            end
            on_retry = lambda do |error, _failures, _delay|
              next if error.is_a?(Rejoin)
              @logger.debug(self, "joining group #{@group.group_id.inspect}: #{error.class}: #{error.message}")
              @coordinator.invalidate! unless error.is_a?(KafkaError) # transport trouble: the coordinator may have moved
            end
            Retry.until_deadline(nil, backoff: @backoff, classify: classify, on_retry: on_retry) do
              check_closing!
              drop_assignment_if_membership_gone
              join = join_group
              sync = sync_group(join)
              finish_join(sync)
            end
          end

          def join_group
            advance!(:joining)
            stop_heartbeat
            @rejoin_reason = nil
            @topic_watch.clear
            @topics = resolve_topics unless @patterns.empty? # fresh: a join is also a metadata check
            @coordinator.ensure!
            check_closing!
            if @group.static? && @coordinator.version_for(JOIN) < STATIC_MEMBERSHIP_JOIN_VERSION
              raise UnsupportedVersionError, "group #{@group.group_id.inspect}: static membership (group_instance_id) " \
                "needs JoinGroup v#{STATIC_MEMBERSHIP_JOIN_VERSION} or newer, but the broker only supports up to " \
                "v#{@coordinator.version_for(JOIN)}"
            end
            message = JOIN.new(group_id: @group.group_id, session_timeout_ms: ms(@group.session_timeout),
              rebalance_timeout_ms: ms(@group.rebalance_timeout), member_id: @member_id,
              group_instance_id: @group.group_instance_id, protocol_type: PROTOCOL_TYPE, protocols: protocols)
            response = @coordinator.request(message)
            code = response.error_code
            case code
            when 0
              @member_id = response.member_id
              @generation = response.generation_id
              @lost = false # a loss reported for the previous generation does not apply to this one
              @leader = response.leader == @member_id
              @protocol_name = response.protocol_name
              @alive_at = Runtime::CLOCK.call
              @joins += 1
              response
            when Codes::MEMBER_ID_REQUIRED
              @member_id = response.member_id
              raise Rejoin
            when Codes::INCONSISTENT_GROUP_PROTOCOL
              raise Errors.exception_for(code, "JoinGroup of group #{@group.group_id.inspect}: no partition assignor " \
                "(#{@group.assignors.map(&:name).join(", ")}) is supported by all members; align partition_assignors")
            else
              rejoin_on(code)
              Errors.raise_for(code, "JoinGroup of group #{@group.group_id.inspect}")
            end
          end

          # The answers JoinGroup and SyncGroup treat alike: the member id is unknown or the group is rebalancing
          # (join again), the coordinator is in trouble (join again after a pause), the instance id was fenced (fatal).
          # Returns for any other code.
          def rejoin_on(code)
            case code
            when Codes::UNKNOWN_MEMBER_ID
              @member_id = ""
              raise Rejoin
            when Codes::REBALANCE_IN_PROGRESS then raise Rejoin
            when *Codes::COORDINATOR_TROUBLE
              @coordinator.error_seen(code)
              raise Rejoin.new(backoff: true)
            when Codes::FENCED_INSTANCE_ID then raise Errors.exception_for(code, fence_context)
            end
          end

          def protocols
            plain = Protocol::ConsumerProtocol.encode_subscription(@topics, rack_id: @settings.client_rack)
            @group.assignors.map do |a|
              # An assignor that wants to know what this member owns (sticky) builds its own subscription. A
              # cooperative one is told what is held right now (an eager member has given everything up before it
              # joins, so nothing), the eager sticky one the previous assignment.
              blob = if a.respond_to?(:subscription_metadata)
                owned = Assignors.cooperative?(a) ? @fetcher.positions.assignment : @owned
                a.subscription_metadata(@topics, owned: owned, generation: @owned_generation, rack_id: @settings.client_rack)
              else
                plain
              end
              JOIN::JoinGroupRequestProtocol.new(name: a.name, metadata: blob)
            end
          end

          def sync_group(join)
            advance!(:syncing)
            assignments = @leader ? compute_assignments(join) : []
            message = SYNC.new(group_id: @group.group_id, generation_id: @generation, member_id: @member_id,
              group_instance_id: @group.group_instance_id, protocol_type: PROTOCOL_TYPE,
              protocol_name: @protocol_name, assignments: assignments)
            response = @coordinator.request(message, timeout: @group.rebalance_timeout)
            code = response.error_code
            case code
            when 0
              @alive_at = Runtime::CLOCK.call
              response
            when Codes::ILLEGAL_GENERATION then raise Rejoin
            else
              rejoin_on(code)
              Errors.raise_for(code, "SyncGroup of group #{@group.group_id.inspect}")
            end
          end

          # The leader decides who gets what, using the metadata of every subscribed topic.
          def compute_assignments(join)
            assignor = @group.assignors.find {|a| a.name == @protocol_name} or
              raise Errors.exception_for(Codes::INCONSISTENT_GROUP_PROTOCOL,
                "the group chose the partition assignor #{@protocol_name.inspect}, which this consumer " \
                "does not have (partition_assignors: #{@group.assignors.map(&:name).join(", ")})")
            members = join.members.map {|m| member_from(m)}
            topics = members.flat_map(&:topics).uniq
            @cluster.refresh_metadata!(topics: topics, force: true)
            @topic_watch.report_errors(topics)
            counts = @topic_watch.counts(topics)
            result = Assignors.call(assignor, members, counts, partition_racks(members, topics))
            @topic_watch.remember(topics, counts)
            members.map do |m|
              tps = result.fetch(m.member_id) {[]}.map {|tp| TopicPartition.wrap(tp)}
              SYNC::SyncGroupRequestAssignment.new(member_id: m.member_id,
                assignment: Protocol::ConsumerProtocol.encode_assignment(tps))
            end
          end

          # {TopicPartition => [racks of the brokers holding a replica]} from the cached metadata; nil unless some
          # member has a rack (nothing to match then).
          def partition_racks(members, topics)
            return nil unless members.any? {|m| m.rack_id && !m.rack_id.empty?}
            snapshot = @cluster.cached_metadata or return nil
            topics.each_with_object({}) do |topic, acc|
              info = snapshot.topics[topic]
              next unless info && info.error_code.zero?
              info.partitions.each do |p|
                racks = p.replicas.filter_map {|id| snapshot.brokers[id]&.rack}.uniq
                acc[TopicPartition.new(topic, p.partition)] = racks unless racks.empty?
              end
            end
          end

          def member_from(entry)
            sub = Protocol::ConsumerProtocol.decode_subscription(entry.metadata)
            Assignors::Member.new(member_id: entry.member_id, group_instance_id: entry.group_instance_id,
              topics: sub.topics, user_data: sub.user_data, owned_partitions: sub.owned_partitions.map {|tp| TopicPartition.wrap(tp)},
              generation_id: sub.generation_id, rack_id: sub.rack_id)
          rescue Protocol::Error => e
            raise Error, "group #{@group.group_id.inspect}: the subscription of member #{entry.member_id.inspect} " \
              "cannot be decoded: #{e.message}"
          end

          def finish_join(sync)
            assignment = Protocol::ConsumerProtocol.decode_assignment(sync.assignment)
            partitions = assignment.partitions.map {|tp| TopicPartition.wrap(tp)}.uniq
            return finish_cooperative(partitions) if cooperative?
            @owned = partitions
            @owned_generation = @generation
            start_heartbeat
            begin
              committed = @committer.fetch(partitions)
            rescue Error => e
              raise unless e.transient?
              raise Rejoin.new("fetching committed offsets failed: #{e.message}", backoff: true)
            end
            stop_if_failed # the heartbeat may have ended the membership while the offsets were fetched
            return if membership_lost? # an expired generation's assignment is never installed
            known = committed.compact
            @committer.seed(partitions, known)
            @fetcher.assign(partitions, known, hold: true)
            @topic_watch.record(@topics) unless @leader && @topic_watch.known? # (the leader counted for its assignment)
            stop_if_failed
            # Lost while the metadata was refreshed: leave the partitions held (the next rebalance gives them up).
            return if membership_lost?
            transition!(:stable)
            now = @clock.call
            @next_commit_at = now + @group.auto_commit_interval
            @next_check_at = now + @group.metadata_check_interval
            invoke_callback(:on_assigned, partitions)
            return if membership_lost? # lost during on_assigned: stay held, the rebalance runs on_lost
            @fetcher.release(partitions)
          end

          # The cooperative version of finish_join: `partitions` is the whole new assignment, the member may still hold
          # some of its old one. What it holds and is not assigned again is revoked (on_revoked, commit), what is new
          # is assigned (on_assigned), what stays is neither told nor interrupted: no callback, and its positions and
          # buffers are never touched. After a revocation the member rejoins at once, because the revoked partitions
          # are left for the next rebalance to give to their new owners.
          def finish_cooperative(partitions)
            held = @fetcher.positions.assignment
            revoked = held - partitions
            added = partitions - held
            start_heartbeat
            begin
              committed = @committer.fetch(added)
            rescue Error => e
              raise unless e.transient?
              raise Rejoin.new("fetching committed offsets failed: #{e.message}", backoff: true)
            end
            stop_if_failed
            return if membership_lost?
            known = committed.compact
            @committer.seed(added, known)
            if revoked.empty?
              transition!(:stable)
            else
              # still rebalancing while the revoked partitions are given up (their commit is made under the new
              # generation, which the committer accepts in this state)
              transition!(:rebalancing)
              give_up_partitions(revoked, callback: :on_revoked, commit: @group.enable_auto_commit)
              instrument_rebalance(:revoked, :rebalance, revoked: revoked.size) if @instrumenter
              return if membership_lost? # the rebalance that follows runs on_lost for what is left
              transition!(:stable)
            end
            now = @clock.call
            @next_commit_at = now + @group.auto_commit_interval
            @next_check_at = now + @group.metadata_check_interval
            @fetcher.assign(partitions, known, hold: true) # (only the new ones are held, and only they are seeked)
            @owned = partitions
            @owned_generation = @generation
            @topic_watch.record(@topics) unless @leader && @topic_watch.known?
            stop_if_failed
            return if membership_lost?
            invoke_callback(:on_assigned, added)
            return if membership_lost?
            @fetcher.release(added)
            request_rejoin(:rebalance) unless revoked.empty?
          end

          def membership_lost? = @lost || @rejoin_reason == :lost

          # :failed is terminal: never overwrite it with :stable, never run on_assigned or release partitions of a
          # consumer whose fetcher is fatal.
          def stop_if_failed
            raise Closing if @state == :failed
          end

          # The next step of a join: a member that failed meanwhile (the heartbeat was fenced while this fiber waited
          # for the broker) stays :failed and the fiber ends.
          def advance!(to)
            stop_if_failed
            transition!(to)
          end

          def transition!(to)
            return if to == @state
            unless TRANSITIONS.fetch(@state).include?(to)
              raise IllegalTransition, "group #{@group.group_id.inspect}: the member cannot move from #{@state} to #{to}"
            end
            @state = to
          end

          # ---- heartbeat ----

          def start_heartbeat
            stop_heartbeat
            @heartbeat = Heartbeat.new(coordinator: @coordinator, settings: @settings,
              group: @group, identity: identity, handler: self).start(@parent)
          end

          def stop_heartbeat
            heartbeat = @heartbeat
            @heartbeat = nil
            return unless heartbeat
            @heartbeats_total += heartbeat.beats
            @alive_at = heartbeat.last_success if heartbeat.last_success
            heartbeat.stop
          end

          # Stops the heartbeat and the member fiber (unless this is that fiber); `drop_connection` also closes the
          # coordinator connection when the fiber was in the middle of a join, `forget_task` lets `start` begin again.
          def stop_fibers(drop_connection: false, forget_task: false)
            stop_heartbeat
            midway = MIDWAY_STATES.include?(@state)
            task = @task
            @task = nil if forget_task
            in_member = task && task.equal?(Async::Task.current?)
            task.stop unless in_member || task.nil?
            @coordinator.drop_connection! if drop_connection && midway && !in_member
          end

          # ---- callbacks ----

          # Runs one callback with the partitions, bounded by rebalance_timeout; it raising or timing out is only
          # logged. `check_closing` ends the member fiber when the callback closed the consumer.
          def invoke_callback(name, partitions, check_closing: true)
            callback = @callbacks[name] or return
            @in_callback = true # the callback must not unsubscribe (that would run it again)
            begin
              Async::Task.current.with_timeout(@group.rebalance_timeout, CallbackDeadline) {callback.call(partitions.dup)}
            rescue CallbackDeadline
              @logger.warn(self, "#{name} callback of group #{@group.group_id.inspect} took longer than " \
                "rebalance_timeout (#{@group.rebalance_timeout}s); continuing without it")
            rescue CallbackTimeout
              raise # the outer close_timeout deadline, not this callback's own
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

          # ---- leaving, closing, failing ----

          def leave_group(reason, closing: false)
            return if @member_id.empty?
            reason = self.class.clamp_reason(reason)
            # Static members keep their instance id (and partitions) across restarts: they only send LeaveGroup
            # when asked to on close; dynamic ones always, unless leave_on_close is off.
            return if closing ? !@group.leave_on_close : @group.static?
            @coordinator.ensure!(attempts: 2)
            # v3+ lists the leaving members, older versions carry the single member id (the codec refuses the other).
            version = @coordinator.version_for(LEAVE)
            request = if version >= 3
              member = LEAVE::MemberIdentity.new(member_id: @member_id, group_instance_id: @group.group_instance_id,
                reason: reason)
              LEAVE.new(group_id: @group.group_id, members: [member])
            else
              LEAVE.new(group_id: @group.group_id, member_id: @member_id)
            end
            response = @coordinator.request(request, version: version, timeout: @settings.request_timeout)
            code = response.error_code
            code = response.members.first&.error_code || 0 if code.zero? && !response.members.nil? && !response.members.empty?
            if !code.zero? && code != Codes::UNKNOWN_MEMBER_ID
              @logger.warn(self, "LeaveGroup of group #{@group.group_id.inspect} answered #{Errors.for_code(code).name}")
            end
          # Not `rescue Error` + transient?: leaving is best effort, every broker or transport failure is only logged.
          rescue ConnectionError, NoBrokerAvailableError, KafkaError => e
            @logger.warn(self, "LeaveGroup of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          def final_steps(commit, deadline = nil, reason = nil)
            return if @state == :failed
            commit = @group.enable_auto_commit if commit.nil?
            left = deadline ? deadline - @clock.call : @group.close_timeout
            raise CallbackTimeout if left <= 0 # the earlier steps of close used all of close_timeout
            Async::Task.current.with_timeout(left, CallbackTimeout) do
              if @mode == :subscribed
                joined = joined?
                # (a rebalance in progress already ran on_revoked)
                callback = closing_callback if joined && !@in_callback && @state != :rebalancing
                give_up_assignment(callback: callback, commit: commit && joined, release: false, check_closing: false)
                leave_group(reason || DEFAULT_REASONS[:close], closing: true) unless @member_id.empty?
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
            stop_heartbeat
            @logger.warn(self, "group #{@group.group_id.inspect}: fatal #{error.class}: #{error.message}")
            @fetcher.fatal!(error, message: "consumer group #{@group.group_id.inspect} (member " \
              "#{@member_id.inspect}): #{error.message}")
            @wakeup.set
          end

          def fence_context = Codes.fence_message(@group.group_id, @group.group_instance_id)

          def ms(seconds) = (seconds * 1000).round
        end
      end
    end
  end
end
