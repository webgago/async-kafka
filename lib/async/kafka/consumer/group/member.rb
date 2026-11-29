# frozen_string_literal: true

require "async"
require "console"

require_relative "../../errors"
require_relative "../../retry"
require_relative "../../deadline"
require_relative "../../wakeup"
require_relative "../../protocol"
require_relative "../assignors"
require_relative "settings"
require_relative "coordinator"
require_relative "committer"
require_relative "heartbeat"

module Async
  module Kafka
    class Consumer
      module Group
        # Membership in one consumer group (the classic protocol, eager rebalancing) and everything that has to
        # happen on a timer for the consumer: auto-commit, the poll-interval check, topic-change detection. All of
        # it runs in ONE fiber (`run`), never in the application's `poll`; only the heartbeat has a fiber of its
        # own (see Heartbeat), so a slow handler never delays either.
        #
        # States (`state`), with the moves TRANSITIONS allows (anything else raises IllegalTransition):
        # :unjoined -> :rebalancing (the previous assignment is being given up: callbacks, commit) -> :joining ->
        # :syncing -> :stable. :failed after a fatal error, :closed once the member is shut down. `closed?` is not
        # `state == :closed`: it is true from the moment `close` starts (a latch, @closing), while the state only
        # becomes :closed when close is over, so that commits from on_revoked still see the state they need.
        # The other instance variables are data, not states: @mode (what the application asked for), @idle (poll
        # was not called; the state is :unjoined meanwhile), @lost (the identity is no longer valid), @in_callback,
        # @rejoin_reason (the pending request to rejoin) and @snapshot (partition counts at join time).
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
        class Member
          JOIN = Protocol::Messages::JoinGroupRequest
          SYNC = Protocol::Messages::SyncGroupRequest
          LEAVE = Protocol::Messages::LeaveGroupRequest
          PROTOCOL_TYPE = "consumer"
          STATIC_MEMBERSHIP_JOIN_VERSION = 5
          COMMIT_STATES = %i[stable rebalancing].freeze
          MIDWAY_STATES = %i[joining syncing].freeze

          # The allowed moves of `state`; staying in the same state is always allowed. :failed -> :unjoined is
          # `unsubscribe` forgetting the subscription; :failed -> :closed is an orphaned member.
          TRANSITIONS = {
            unjoined: %i[rebalancing failed closed],
            rebalancing: %i[joining unjoined failed closed],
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
            @backoff = Retry::Backoff.from(settings)
            @group = group
            @parent = parent
            @on_abandon = on_abandon
            @clock = settings.clock
            @mode = :none
            @state = :unjoined
            @member_id = ""
            @generation = -1
            @leader = false
            @protocol_name = nil
            @topics = nil
            @callbacks = {}
            @rejoin_reason = nil
            @lost = false
            @idle = false
            @last_poll_at = @clock.call
            @wakeup = Wakeup.new
            @next_commit_at = nil
            @next_check_at = nil
            @snapshot = nil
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
          def subscribe(topics, callbacks)
            raise StateError, "the consumer is closed" if @closing
            changed = @topics != topics
            @topics = topics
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
            if !@lost && COMMIT_STATES.include?(@state) && @generation >= 0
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
            Console.warn(self, "group #{@group.group_id.inspect}: membership lost (#{reason}); rejoining")
            request_rejoin(:lost)
          end

          def fatal!(error) = fail!(error)

          # The task that created the consumer is gone (see Heartbeat): drop everything without LeaveGroup or a
          # commit, so the broker's session timeout evicts the member like any dead process.
          def orphaned!
            return if @closing
            Console.warn(self, "group #{@group.group_id.inspect}: the task that created the consumer ended without " \
              "closing it; abandoning the membership (the broker evicts it after session_timeout)")
            @closing = true
            transition!(:closed)
            stop_heartbeat
            @on_abandon&.call
            @task.stop if @task && !@task.equal?(Async::Task.current?)
          end

          # Leaves the group (see Consumer#unsubscribe) and forgets the subscription; the member can be used again.
          def unsubscribe
            current = Async::Task.current?
            if @in_callback || (@task && @task.equal?(current))
              raise StateError, "unsubscribe cannot be called from a rebalance callback"
            end
            return if @mode == :none || @closing
            mode = @mode
            stop_heartbeat
            midway = MIDWAY_STATES.include?(@state)
            task = @task
            @task = nil
            task&.stop
            @coordinator.drop_connection! if midway
            begin
              Async::Task.current.with_timeout(@group.close_timeout, CallbackTimeout) do
                partitions = @fetcher.positions.assignment
                close_callback = membership_lost? ? :on_lost : :on_revoked
                joined = mode == :manual || (COMMIT_STATES.include?(@state) && @generation >= 0)
                unless partitions.empty?
                  @fetcher.hold(partitions)
                  run_callback_for_close(partitions, close_callback) if mode == :subscribed && joined && @state != :rebalancing
                  commit_on_revoke if joined
                  @fetcher.revoke(partitions)
                  @committer.forget(partitions)
                end
                leave_group("the consumer unsubscribed", closing: true) if mode == :subscribed && !@member_id.empty?
              end
            rescue CallbackTimeout
              Console.warn(self, "unsubscribing from group #{@group.group_id.inspect} took longer than close_timeout")
            ensure
              reset_identity
              @mode = :none
              transition!(:unjoined)
              @topics = nil
              @callbacks = {}
              @rejoin_reason = nil
              @idle = false
              @snapshot = nil
              @next_commit_at = nil
              @next_check_at = nil
            end
          end

          # Stops the member: callbacks, commit and LeaveGroup (bounded by close_timeout, or by `deadline`, a
          # Deadline::CLOCK reading, when the caller already spent part of it), then its fibers.
          # Idempotent; callable from any fiber, including from inside a callback.
          def close(commit:, deadline: nil)
            return if @closing
            @closing = true
            return unless Async::Task.current?
            @wakeup.set
            in_member = @task && @task.equal?(Async::Task.current?)
            stop_heartbeat
            midway = MIDWAY_STATES.include?(@state)
            @task.stop unless in_member || @task.nil?
            @coordinator.drop_connection! if midway && !in_member
            final_steps(commit, deadline)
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
            stop_heartbeat
            task = @task
            task.stop if task && !task.equal?(Async::Task.current?)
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
            return orphaned! unless Async::Task.current.parent.equal?(@parent)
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
            return orphaned! unless Async::Task.current.parent.equal?(@parent)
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
            offsets = @committer.changed(@fetcher.committable_positions)
            return if offsets.empty?
            @committer.commit(offsets)
          rescue CommitFailedError => e
            Console.warn(self, "auto-commit failed: #{e.message}")
          rescue Error => e
            Console.warn(self, "auto-commit of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          # A subscribed topic that gained partitions (or appeared) needs a new assignment.
          def check_topics(now)
            return if now < @next_check_at
            @next_check_at = now + @group.metadata_check_interval
            return unless @snapshot
            topics = @snapshot_topics
            begin
              # One attempt, through the cluster's tracker: it shares the request with whoever else needs these topics.
              tracker = @cluster.metadata_tracker
              return unless tracker.wait(tracker.stale!(topics), until_failure: true)
            # Not `rescue Error` + transient?: any broker or transport failure, retriable or not, only skips this check.
            rescue ConnectionError, NoBrokerAvailableError, KafkaError, ClosedError => e
              Console.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
              return
            end
            report_topic_errors(topics)
            return if partition_counts(topics) == @snapshot
            Console.info(self, "group #{@group.group_id.inspect}: partition counts of #{topics.join(", ")} changed; rejoining")
            request_rejoin(:metadata)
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
            Console.warn(self, "group #{@group.group_id.inspect}: poll was not called for #{@group.max_poll_interval}s " \
              "(max_poll_interval); leaving the group, it is rejoined by the next poll")
            transition!(:rebalancing)
            revoke_assignment(lost: false)
            stop_heartbeat
            leave_group("consumer poll timeout has expired")
            reset_identity
            @snapshot = nil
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
            revoke_assignment(lost: lost)
            reset_identity if lost
            join_and_sync
          end

          def revoke_assignment(lost:)
            partitions = @fetcher.positions.assignment
            return if partitions.empty?
            @fetcher.hold(partitions)
            if lost
              run_callback(:on_lost, partitions)
            else
              run_callback(:on_revoked, partitions)
              commit_on_revoke
            end
            @fetcher.revoke(partitions)
            @committer.forget(partitions)
          end

          # Like Java, only with enable_auto_commit: an application that commits itself commits what it processed
          # (typically from its on_revoked callback, which runs first).
          def commit_on_revoke
            return unless @group.enable_auto_commit
            offsets = @committer.changed(@fetcher.committable_positions)
            return if offsets.empty?
            @committer.commit(offsets)
          rescue CommitFailedError => e
            Console.warn(self, "commit before the rebalance of group #{@group.group_id.inspect} failed: #{e.message}")
          rescue Error => e
            Console.warn(self, "commit before the rebalance of group #{@group.group_id.inspect} failed: " \
              "#{e.class}: #{e.message}")
          end

          def reset_identity
            @lost = false
            @member_id = ""
            @generation = -1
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
              Console.debug(self, "joining group #{@group.group_id.inspect}: #{error.class}: #{error.message}")
              @coordinator.invalidate! unless error.is_a?(KafkaError) # transport trouble: the coordinator may have moved
            end
            Retry.until_deadline(nil, backoff: @backoff, classify: classify, on_retry: on_retry) do
              check_closing!
              join = join_group
              sync = sync_group(join)
              finish_join(sync)
            end
          end

          def join_group
            advance!(:joining)
            stop_heartbeat
            @rejoin_reason = nil
            @snapshot = nil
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
              @joins += 1
              response
            when Codes::MEMBER_ID_REQUIRED
              @member_id = response.member_id
              raise Rejoin
            when Codes::UNKNOWN_MEMBER_ID
              @member_id = ""
              raise Rejoin
            when Codes::REBALANCE_IN_PROGRESS
              raise Rejoin
            when *Codes::COORDINATOR_TROUBLE
              @coordinator.error_seen(code)
              raise Rejoin.new(backoff: true)
            when Codes::FENCED_INSTANCE_ID
              raise Errors.exception_for(code, fence_context)
            when Codes::INCONSISTENT_GROUP_PROTOCOL
              raise Errors.exception_for(code, "JoinGroup of group #{@group.group_id.inspect}: no partition assignor " \
                "(#{@group.assignors.map(&:name).join(", ")}) is supported by all members; align partition_assignors")
            else
              Errors.raise_for(code, "JoinGroup of group #{@group.group_id.inspect}")
            end
          end

          def protocols
            blob = Protocol::ConsumerProtocol.encode_subscription(@topics)
            @group.assignors.map {|a| JOIN::JoinGroupRequestProtocol.new(name: a.name, metadata: blob)}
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
            when 0 then response
            when Codes::REBALANCE_IN_PROGRESS, Codes::ILLEGAL_GENERATION then raise Rejoin
            when Codes::UNKNOWN_MEMBER_ID
              @member_id = ""
              raise Rejoin
            when *Codes::COORDINATOR_TROUBLE
              @coordinator.error_seen(code)
              raise Rejoin.new(backoff: true)
            when Codes::FENCED_INSTANCE_ID then raise Errors.exception_for(code, fence_context)
            else Errors.raise_for(code, "SyncGroup of group #{@group.group_id.inspect}")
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
            report_topic_errors(topics)
            counts = partition_counts(topics)
            result = assignor.assign(members, counts)
            @snapshot_topics = topics
            @snapshot = counts
            members.map do |m|
              tps = result.fetch(m.member_id) {[]}.map {|tp| TopicPartition.wrap(tp)}
              SYNC::SyncGroupRequestAssignment.new(member_id: m.member_id,
                assignment: Protocol::ConsumerProtocol.encode_assignment(tps))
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

          # Topic errors that will not go away by waiting: the subscription names a topic the consumer may not read
          # (TOPIC_AUTHORIZATION_FAILED) or that cannot exist (INVALID_TOPIC_EXCEPTION). Like the Java client's poll,
          # each detection raises the error from the next `poll`; the consumer keeps working on its other topics.
          # UNKNOWN_TOPIC_OR_PARTITION stays "missing": the topic may be created later.
          TOPIC_ERRORS = [Codes::TOPIC_AUTHORIZATION_FAILED, Codes::INVALID_TOPIC_EXCEPTION].freeze
          private_constant :TOPIC_ERRORS

          def report_topic_errors(topics)
            snapshot = @cluster.cached_metadata or return
            topics.each do |topic|
              info = snapshot.topics[topic]
              next unless info && TOPIC_ERRORS.include?(info.error_code)
              @fetcher.report_error(Errors.exception_for(info.error_code,
                "group #{@group.group_id.inspect}: subscribed topic #{topic.inspect}"))
            end
          end

          # {topic => partition count} for the topics that exist in the cached metadata.
          def partition_counts(topics)
            snapshot = @cluster.cached_metadata
            topics.each_with_object({}) do |topic, acc|
              info = snapshot&.topics&.[](topic)
              acc[topic] = info.partitions.size if info && info.error_code.zero? && !info.partitions.empty?
            end
          end

          def finish_join(sync)
            assignment = Protocol::ConsumerProtocol.decode_assignment(sync.assignment)
            partitions = assignment.partitions.map {|tp| TopicPartition.wrap(tp)}.uniq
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
            record_snapshot
            stop_if_failed
            # Lost while the metadata was refreshed: leave the partitions held (the next rebalance gives them up).
            return if membership_lost?
            transition!(:stable)
            now = @clock.call
            @next_commit_at = now + @group.auto_commit_interval
            @next_check_at = now + @group.metadata_check_interval
            run_callback(:on_assigned, partitions)
            return if membership_lost? # lost during on_assigned: stay held, the rebalance runs on_lost
            @fetcher.release(partitions)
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

          # Followers did not compute the counts; they note what they see for their own topics.
          def record_snapshot
            return if @leader && @snapshot
            @snapshot_topics = @topics
            begin
              # The cached metadata of these topics is good when none is older than the cluster's metadata_min_age.
              @cluster.metadata_tracker.ensure_fresh(@topics, max_age: @cluster.metadata_min_age, until_failure: true)
            # Not `rescue Error` + transient?: any broker or transport failure, retriable or not, is only logged.
            rescue ConnectionError, NoBrokerAvailableError, KafkaError, ClosedError => e
              Console.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
            end
            report_topic_errors(@topics)
            @snapshot = partition_counts(@topics)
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
            heartbeat.stop
          end

          # ---- callbacks ----

          def run_callback(name, partitions)
            callback = @callbacks[name]
            return unless callback
            @in_callback = true
            begin
              Async::Task.current.with_timeout(@group.rebalance_timeout, CallbackDeadline) {callback.call(partitions.dup)}
            rescue CallbackDeadline
              Console.warn(self, "#{name} callback of group #{@group.group_id.inspect} took longer than " \
                "rebalance_timeout (#{@group.rebalance_timeout}s); continuing without it")
            rescue CallbackTimeout
              raise # the outer close_timeout deadline, not this callback's own
            rescue StandardError => e
              Console.warn(self, "#{name} callback of group #{@group.group_id.inspect} raised #{e.class}: #{e.message}", e)
            ensure
              @in_callback = false
            end
            check_closing!
          end

          def check_closing!
            raise Closing if @closing
          end

          # ---- leaving, closing, failing ----

          def leave_group(reason, closing: false)
            return if @member_id.empty?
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
              Console.warn(self, "LeaveGroup of group #{@group.group_id.inspect} answered #{Errors.for_code(code).name}")
            end
          # Not `rescue Error` + transient?: leaving is best effort, every broker or transport failure is only logged.
          rescue ConnectionError, NoBrokerAvailableError, KafkaError => e
            Console.warn(self, "LeaveGroup of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          def final_steps(commit, deadline = nil)
            return if @state == :failed
            commit = @group.enable_auto_commit if commit.nil?
            left = deadline ? deadline - Deadline::CLOCK.call : @group.close_timeout
            raise CallbackTimeout if left <= 0 # the earlier steps of close used all of close_timeout
            Async::Task.current.with_timeout(left, CallbackTimeout) do
              if @mode == :subscribed
                joined = COMMIT_STATES.include?(@state) && @generation >= 0
                partitions = @fetcher.positions.assignment
                # (a rebalance in progress already ran on_revoked)
                if joined && !partitions.empty? && !@in_callback && @state != :rebalancing
                  @fetcher.hold(partitions)
                  # membership already lost (e.g. heartbeat loss while housekeeping): the partitions are no longer ours
                  run_callback_for_close(partitions, membership_lost? ? :on_lost : :on_revoked)
                end
                commit_now if commit && joined
                leave_group("the consumer is closing", closing: true) unless @member_id.empty?
                reset_identity
              elsif commit
                commit_now
              end
            end
          rescue CallbackTimeout
            Console.warn(self, "closing group #{@group.group_id.inspect} took longer than close_timeout " \
              "(#{@group.close_timeout}s); giving up")
          end

          def run_callback_for_close(partitions, name = :on_revoked)
            callback = @callbacks[name] or return
            @in_callback = true # the callback must not unsubscribe (that would run it again)
            Async::Task.current.with_timeout(@group.rebalance_timeout, CallbackDeadline) {callback.call(partitions.dup)}
          rescue CallbackDeadline
            Console.warn(self, "#{name} callback took longer than rebalance_timeout during close")
          rescue CallbackTimeout
            raise # the outer close_timeout deadline, not this callback's own
          rescue StandardError => e
            Console.warn(self, "#{name} callback raised #{e.class}: #{e.message}", e)
          ensure
            @in_callback = false
          end

          def commit_now
            offsets = @committer.changed(@fetcher.committable_positions)
            @committer.commit(offsets) unless offsets.empty?
          rescue CommitFailedError => e
            Console.warn(self, "commit while closing group #{@group.group_id.inspect} failed: #{e.message}")
          rescue Error => e
            Console.warn(self, "commit while closing group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
          end

          def fail!(error)
            return if @closing || @state == :failed
            transition!(:failed)
            stop_heartbeat
            Console.warn(self, "group #{@group.group_id.inspect}: fatal #{error.class}: #{error.message}")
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
