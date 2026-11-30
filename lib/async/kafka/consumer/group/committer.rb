# frozen_string_literal: true

require "async"

require_relative "../../errors"
require_relative "../../retry"
require_relative "../../instrumentation"
require_relative "../../deadline"
require_relative "coordinator"

module Async
  module Kafka
    class Consumer
      module Group
        # Who is committing: the member id and generation of the group membership, or the anonymous identity of a
        # consumer that only has a group id (manual assignment): no member id, generation -1.
        Identity = Data.define(:member_id, :generation, :instance_id) do
          def anonymous? = generation.negative?
        end
        ANONYMOUS = Identity.new(member_id: "", generation: -1, instance_id: nil).freeze

        # OffsetCommit and OffsetFetch against the group coordinator, with retries.
        #
        # `identity` is called once when a commit starts, and again after every retry delay, and returns the Identity
        # to commit under (or raises CommitFailedError when the member is not in a state to commit). A commit whose
        # identity changed while it was retrying fails with CommitFailedError instead of committing under the new one. Offsets are "next offset to read".
        # The committer remembers what it committed (or fetched at assignment) per partition, so unchanged
        # offsets are never sent again.
        class Committer
          COMMIT = Protocol::Messages::OffsetCommitRequest
          FETCH = Protocol::Messages::OffsetFetchRequest
          # Partition errors worth another attempt after the coordinator was looked up again.
          RETRIABLE_COMMIT = (Codes::COORDINATOR_TROUBLE + [Codes::REQUEST_TIMED_OUT]).freeze

          MIN_BUDGET = 0.001

          attr_reader :commits

          # `on_membership_error` is called as (code, identity) when the broker says the identity is no longer valid.
          # `closed` answers whether the consumer is finished (not merely closing: the commit of the revoke step
          # still has to go through): a commit that was waiting out a backoff or a coordinator lookup then raises
          # ConsumerClosedError instead of writing offsets of a closed consumer.
          # `consumer_protocol` (KIP-848): the identity's generation is a member epoch, and OffsetFetch v9+ carries
          # the member id and epoch of the member that asks.
          def initialize(coordinator:, settings:, identity:, on_membership_error: nil, closed: -> {false}, consumer_protocol: false)
            @closed = closed
            @consumer_protocol = consumer_protocol
            @coordinator = coordinator
            @settings = settings
            @instrumenter = settings.runtime.instrumenter if settings.respond_to?(:runtime) # (a test double may lack one)
            @backoff = Retry::Backoff.from(settings)
            @identity = identity
            @on_membership_error = on_membership_error
            @committed = {}
            @revisions = Hash.new(0) # bumped on every write of @committed for a partition, see #commit
            @commits = 0
          end

          def group_id = @coordinator.group_id

          # {tp => offset} as last committed (or fetched at assignment) by this consumer.
          def committed_offsets = @committed.dup

          # Replaces what is known about `tps`: `known` ({tp => offset}) are the broker's committed offsets, the other
          # partitions have none.
          def seed(tps, known)
            tps.each {|tp| store(tp, nil)}
            known.each {|tp, offset| store(tp, offset)}
          end

          def forget(tps) = tps.each {|tp| store(tp, nil)}

          # The offsets in `offsets` that differ from what is already committed.
          def changed(offsets) = offsets.reject {|tp, offset| @committed[tp] == offset}

          # Commits {tp => offset}; returns the offsets that were stored (empty when nothing changed). A partition whose
          # committed state was written by anything else while this one was being retried (another commit, even
          # one that put the same offset back, a rebalance) is dropped, so a retry never overwrites a newer commit
          # (nor the committed cache): that is tracked with a revision per partition, not by comparing offsets. Retriable
          # failures (coordinator moving, loading) are retried for up to `timeout` seconds; a membership error raises
          # CommitFailedError; anything else raises the broker's error.
          def commit(offsets, timeout: @settings.api_timeout)
            instrumenter = @instrumenter
            return perform_commit(offsets, timeout) if instrumenter.nil? || changed(offsets).empty? # (nothing to store: no request, no event)
            started = @settings.clock.call
            stored = nil
            failure = nil
            begin
              stored = perform_commit(offsets, timeout)
            rescue Exception => e # rubocop:disable Lint/RescueException
              failure = e
              raise
            ensure
              instrumenter.call(Instrumentation::Events::CONSUMER_COMMIT, {
                group_id: group_id, duration: @settings.clock.call - started, offsets: (stored || offsets).dup,
                partitions: (stored || offsets).size, committed: !failure && !stored.nil? && !stored.empty?,
                error: failure&.class&.name, error_code: failure.respond_to?(:code) ? failure.code : nil
              })
            end
          end

          def perform_commit(offsets, timeout)
            pending = changed(offsets)
            return {} if pending.empty?
            issued_over = pending.keys.to_h {|tp| [tp, @revisions[tp]]}
            clock = @settings.clock
            started = clock.call
            left = -> {timeout - (clock.call - started)}
            stored = {}
            # Every attempt of this commit is made under the identity it was issued with: a retry must never be
            # accepted under a newer generation after a rebalance.
            identity = @identity.call
            # The broker's verdict on a partition (or a membership refusal) is final even when it names a retriable
            # code: it is raised from the attempt and must not be mistaken for a transient failure of the attempt.
            final = nil
            # a transient error from the coordinator lookup or the transport is retried; the answers of OffsetCommit are
            # classified in attempt_commit and raised unchanged
            classify = ->(error, _attempt) {error.is_a?(Error) && error.transient? && !error.equal?(final) ? :retry : :raise}
            on_timeout = ->(last_error) {last_error || Error.new("committing offsets of group #{group_id.inspect} did not complete in #{timeout}s")}
            Retry.until_deadline(started + timeout, backoff: @backoff, classify: classify, timeout: on_timeout,
              clock: clock) do |attempt|
              if attempt > 1 # woke up after a retry delay
                check_open!
                current = @identity.call
                raise identity_changed(identity, current) unless current == identity
                # a later commit of the same partition was stored while this one was waiting: it wins, never overwrite it
                drop_superseded(pending, issued_over)
                next stored if pending.empty?
              end
              check_open!
              @coordinator.ensure!(deadline: [left.call, 0].max, abandon: @closed)
              check_open!
              # The lookup (or joining another fiber's lookup) can suspend this fiber for a long time, long enough
              # for a newer commit of the same partition to complete: check again right before every send,
              # the first one included, with nothing that suspends in between.
              drop_superseded(pending, issued_over)
              next stored if pending.empty?
              retriable, final = attempt_commit(pending, identity, stored, left.call, issued_over) # the lookup used part of it
              raise final if final
              next stored if pending.empty?
              raise Retry::Again.new(retriable)
            end
          end

          # {tp => offset or nil (nothing committed)} from OffsetFetch. Retries what is retriable (including
          # UNSTABLE_OFFSET_COMMIT: a transaction has pending offsets) for up to `timeout` seconds.
          def fetch(tps, timeout: @settings.api_timeout)
            return {} if tps.empty?
            clock = @settings.clock
            started = clock.call
            left = -> {timeout - (clock.call - started)}
            closed = "the consumer was closed before the read of the committed offsets finished"
            Retry.until_deadline(started + timeout, backoff: @backoff, classify: Retry::TRANSIENT, clock: clock) do
              check_open!(closed)
              @coordinator.ensure!(deadline: [left.call, 0].max, abandon: @closed)
              check_open!(closed)
              attempt_fetch(tps, left.call) # the lookup used part of the budget
            end
          end

          private

          def check_open!(message = "the consumer was closed before the commit finished")
            return unless @closed.call
            # a lookup that was running while the consumer closed may have dialed again: nothing of a closed consumer
            # keeps a socket
            @coordinator.drop_connection!
            raise ConsumerClosedError, message
          end

          # Removes from `pending` the partitions whose committed state was written by anything else since this commit
          # was issued (`issued_over`: their revisions then): that write wins, an older offset is never sent.
          def drop_superseded(pending, issued_over)
            pending.delete_if {|tp, _| @revisions[tp] != issued_over[tp]}
          end

          # The only writer of @committed (nil forgets the partition).
          def store(tp, offset)
            @revisions[tp] += 1
            offset.nil? ? @committed.delete(tp) : @committed[tp] = offset
            offset
          end

          # One OffsetCommit. Moves committed partitions out of `pending` into `stored` (unless the partition's cache was
          # written meanwhile, see `issued_over`). Returns
          # [retriable error that is left or nil, error to raise or nil].
          # `left` is what remains of the caller's api_timeout: the request (transport overhead included) never
          # outlives it.
          def attempt_commit(pending, identity, stored, left, issued_over)
            message = commit_request(pending, identity)
            response = @coordinator.request(message, timeout: @settings.request_timeout, budget: [left, MIN_BUDGET].max)
            @commits += 1
            retriable = nil
            fatal = nil
            response.topics.each do |topic|
              topic.partitions.each do |part|
                tp = TopicPartition.new(topic.name, part.partition_index)
                next unless pending.key?(tp)
                code = part.error_code
                if code.zero?
                  offset = pending.delete(tp)
                  # the response can arrive after a rebalance re-seeded the partition (or another commit wrote it):
                  # the cache then keeps what that write said, a late answer must not resurrect an offset
                  stored[tp] = store(tp, offset) if @revisions[tp] == issued_over[tp]
                elsif Codes::MEMBERSHIP.include?(code)
                  fatal ||= membership_failure(code, identity)
                elsif RETRIABLE_COMMIT.include?(code)
                  @coordinator.error_seen(code)
                  retriable ||= Errors.exception_for(code, "OffsetCommit of group #{group_id.inspect} for #{tp}")
                else
                  fatal ||= Errors.exception_for(code, "OffsetCommit of group #{group_id.inspect} for #{tp}")
                end
              end
            end
            [retriable, fatal]
          end

          def identity_changed(issued, current)
            CommitFailedError.new(
              "offset commit for group #{group_id.inspect} was issued by member #{issued.member_id.inspect} in " \
              "generation #{issued.generation} and not completed before the group changed (now member " \
              "#{current.member_id.inspect}, generation #{current.generation}): the group rebalanced, so the " \
              "partitions may be processed again by another member.",
              group_id: group_id, member_id: issued.member_id, generation: issued.generation, code: Codes::REBALANCE_IN_PROGRESS
            )
          end

          def membership_failure(code, identity)
            @on_membership_error&.call(code, identity)
            name = Errors.for_code(code).name
            member = identity.anonymous? ? "no group membership" : "member #{identity.member_id.inspect}, generation #{identity.generation}"
            reason = case code
            when Codes::REBALANCE_IN_PROGRESS then "the group is rebalancing"
            when Codes::FENCED_INSTANCE_ID then "another consumer took over the group instance id #{identity.instance_id.inspect}"
            when Codes::FENCED_MEMBER_EPOCH, Codes::STALE_MEMBER_EPOCH then "the member epoch is not current any more (the group moved on)"
            else "the member is not part of the current generation any more"
            end
            CommitFailedError.new(
              "offset commit for group #{group_id.inspect} (#{member}) was refused with #{name}: #{reason}. " \
              "The partitions were (or will be) given to another member, so records returned by earlier polls " \
              "and not yet committed may be processed again there.",
              group_id: group_id, member_id: identity.member_id, generation: identity.generation, code: code
            )
          end

          def commit_request(offsets, identity)
            topics = offsets.group_by {|(topic, _), _| topic}.map do |name, entries|
              partitions = entries.map do |(_, partition), offset|
                COMMIT::OffsetCommitRequestPartition.new(partition_index: partition, committed_offset: offset,
                  committed_leader_epoch: -1, committed_metadata: nil)
              end
              COMMIT::OffsetCommitRequestTopic.new(name: name, partitions: partitions)
            end
            COMMIT.new(group_id: group_id, generation_id_or_member_epoch: identity.generation,
              member_id: identity.member_id, group_instance_id: identity.instance_id, topics: topics)
          end

          def attempt_fetch(tps, left)
            # the version lookup (connection checkout, ApiVersions) is part of the same budget as the request
            limit = Deadline.now + left
            version = @coordinator.version_for(FETCH, budget: left)
            response = @coordinator.request(fetch_request(tps, version, fetch_identity), timeout: @settings.request_timeout,
              version: version, budget: [limit - Deadline.now, MIN_BUDGET].max)
            results = {}
            code = nil
            if version >= 8
              group = response.groups.find {|g| g.group_id == group_id}
              code = group ? group.error_code : Codes::COORDINATOR_NOT_AVAILABLE
              group&.topics&.each do |t|
                t.partitions.each {|p| results[TopicPartition.new(t.name, p.partition_index)] = [p.committed_offset, p.error_code]}
              end
            else
              code = version >= 2 ? response.error_code : 0
              response.topics.each do |t|
                t.partitions.each {|p| results[TopicPartition.new(t.name, p.partition_index)] = [p.committed_offset, p.error_code]}
              end
            end
            check_fetch_code(code, nil)
            tps.to_h do |tp|
              offset, part_code = results[tp]
              check_fetch_code(part_code, tp) if part_code
              [tp, offset && offset >= 0 ? offset : nil]
            end
          end

          def check_fetch_code(code, tp)
            return if code.nil? || code.zero?
            @coordinator.error_seen(code)
            what = "OffsetFetch of group #{group_id.inspect}#{tp && " for #{tp}"}"
            raise Errors.exception_for(code, what)
          end

          # The member that asks, for a group on the consumer protocol (nil: ask anonymously).
          def fetch_identity
            return nil unless @consumer_protocol
            identity = @identity.call
            identity.anonymous? ? nil : identity
          rescue CommitFailedError
            nil
          end

          def fetch_request(tps, version, identity = nil)
            if version >= 8
              topics = tps.group_by(&:topic).map do |name, list|
                FETCH::OffsetFetchRequestTopics.new(name: name, partition_indexes: list.map(&:partition))
              end
              group = if identity && version >= 9
                FETCH::OffsetFetchRequestGroup.new(group_id: group_id, member_id: identity.member_id,
                  member_epoch: identity.generation, topics: topics)
              else
                FETCH::OffsetFetchRequestGroup.new(group_id: group_id, topics: topics)
              end
              FETCH.new(groups: [group], require_stable: true)
            else
              topics = tps.group_by(&:topic).map do |name, list|
                FETCH::OffsetFetchRequestTopic.new(name: name, partition_indexes: list.map(&:partition))
              end
              FETCH.new(group_id: group_id, topics: topics, require_stable: version >= 7)
            end
          end
        end
      end
    end
  end
end
