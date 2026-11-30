# frozen_string_literal: true

require "async"
require "async/condition"
require "set"

require_relative "../errors"
require_relative "../retry"
require_relative "../waiting"
require_relative "../topic_partition"
require_relative "../group_metadata"
require_relative "../consumer/group/coordinator"

module Async
  module Kafka
    class Producer
      # The transaction side of a producer with a `transactional_id` (Java's TransactionManager): the state machine, the transaction coordinator, the partitions of the open transaction and the requests
      # InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, TxnOffsetCommit and EndTxn.
      #
      #   uninitialized -> initializing -> ready -> in_transaction -> committing -> ready
      #                                              in_transaction | abortable_error -> aborting -> ready
      #                                              in_transaction | committing -> abortable_error
      #                                              (any) -> fatal_error
      #
      # The user's calls (init_transactions, begin/commit/abort_transaction, send_offsets) run in the caller's fiber;
      # AddPartitionsToTxn runs in a fiber of its own (`start`, called by the dispatcher) because it is triggered by
      # `produce`: the partitions that records went to since the last request are registered in one batched request,
      # and the Sender holds a partition's batches back (`partition_ready?`) until the broker has confirmed it.
      #
      # Two protocols (`protocol_v2?`, fixed by `init_transactions`): v1 as described above, and v2 (KIP-890 part 2),
      # used when the coordinator's finalized `transaction.version` is 2 or more and its API ranges allow EndTxn v5
      # and TxnOffsetCommit v5. In v2 the client sends no AddPartitionsToTxn and no AddOffsetsToTxn: a partition is
      # usable as soon as a record goes to it (the broker adds it when the Produce v12 arrives), TxnOffsetCommit v5
      # also registers the group, and every EndTxn bumps the epoch (the answer carries the new producer id and
      # epoch, which restart the sequence numbers). That bump also covers what v1 needs InitProducerId for after an
      # abort. A broker that does not finalize transaction.version 2 is spoken to in v1 unchanged.
      #
      # Errors are sorted the way Java does: an answer that proves another producer took over the transactional id
      # (PRODUCER_FENCED, INVALID_PRODUCER_EPOCH), an authorization failure of the transactional id or cluster, or any
      # unexpected answer is fatal (the producer fails with ProducerFatalError, ProducerFencedError for the first kind);
      # a failed delivery, an unknown producer id, a topic or group authorization failure or TRANSACTION_ABORTABLE only
      # ends the transaction (TransactionAbortableError until `abort_transaction`); CONCURRENT_TRANSACTIONS,
      # coordinator movement and the other retriable answers are retried.
      class Transaction
        Code = Errors::Code

        TRANSITIONS = {
          uninitialized: %i[initializing fatal_error],
          initializing: %i[ready fatal_error],
          ready: %i[in_transaction fatal_error],
          in_transaction: %i[committing aborting abortable_error fatal_error],
          committing: %i[ready abortable_error fatal_error],
          aborting: %i[ready fatal_error],
          abortable_error: %i[aborting abortable_error fatal_error],
          fatal_error: []
        }.freeze

        # Answers that prove the transactional id (or its epoch) now belongs to a newer producer.
        FENCED_CODES = [Code::PRODUCER_FENCED, Code::INVALID_PRODUCER_EPOCH].freeze
        # Answers that end the transaction but leave the producer usable.
        ABORTABLE_CODES = [Code::TRANSACTION_ABORTABLE, Code::TOPIC_AUTHORIZATION_FAILED, Code::GROUP_AUTHORIZATION_FAILED,
          Code::FENCED_INSTANCE_ID, Code::UNKNOWN_MEMBER_ID, Code::ILLEGAL_GENERATION, Code::OFFSET_METADATA_TOO_LARGE,
          Code::INVALID_COMMIT_OFFSET_SIZE, Code::UNKNOWN_PRODUCER_ID].freeze

        CoordinatorSettings = Struct.new(:logger, :retry_backoff, :retry_backoff_max, :clock, :random)
        private_constant :CoordinatorSettings

        TRANSACTION_VERSION_FEATURE = "transaction.version"

        INIT = Protocol::Messages::InitProducerIdRequest
        ADD_PARTITIONS = Protocol::Messages::AddPartitionsToTxnRequest
        ADD_OFFSETS = Protocol::Messages::AddOffsetsToTxnRequest
        TXN_OFFSET_COMMIT = Protocol::Messages::TxnOffsetCommitRequest
        END_TXN = Protocol::Messages::EndTxnRequest

        attr_reader :state, :transactional_id

        def initialize(config)
          @config = config
          @transactional_id = config.transactional_id
          @state = :uninitialized
          @error = nil
          @abortable = nil
          @needs_epoch_bump = false
          @v2 = false
          @partitions = Set.new     # confirmed by the broker: the Sender may send to them
          @new_partitions = {}      # waiting to be registered (an ordered set)
          @adding = []              # in the request that is being sent
          @offsets_added = false
          @add_task = nil
          @changed = Async::Condition.new
          @group_coordinators = {}
        end

        # accumulator::   the buffer (asked to discard unsent batches, woken when the state changes)
        # idempotence::   Idempotence, given the producer id and epoch the coordinator hands out
        # cluster::       connections, used as `owner` (the producer's own)
        # on_fatal::      ->(error) the producer cannot go on
        # wake::          -> the dispatcher should look again
        def bind(accumulator:, idempotence:, cluster:, owner:, on_fatal:, wake:)
          @accumulator = accumulator
          @idempotence = idempotence
          @cluster = cluster
          @owner = owner
          @on_fatal = on_fatal
          @wake = wake
          @settings = CoordinatorSettings.new(@config.runtime.logger, @config.retry_backoff, @config.retry_backoff_max,
            @config.clock, @config.random)
          @coordinator = Consumer::Group::Coordinator.new(cluster: cluster, group_id: @transactional_id,
            settings: @settings, key_type: Consumer::Group::Coordinator::TRANSACTION_KEY)
          self
        end

        def in_transaction? = @state == :in_transaction
        def partitions = @partitions.to_a
        def epoch_bump_needed? = @needs_epoch_bump

        # Whether this producer runs transaction protocol v2 (known after init_transactions).
        def protocol_v2? = @v2

        # ---- the user's calls ----

        # Gets the producer id and epoch for the transactional id from the transaction coordinator, which also
        # fences every older producer with that id and aborts the transaction it left open. Retried until it works
        # or `timeout` seconds pass (WaitTimeoutError, the state stays :initializing: call it again). A no-op when
        # already initialized.
        def init_transactions(timeout: nil)
          return self if @state == :ready
          raise_if_failed!
          raise StateError, "init_transactions is not allowed in state #{@state}" unless %i[uninitialized initializing].include?(@state)
          transition!(:initializing) if @state == :uninitialized
          deadline = deadline_for(timeout)
          response = guarded {init_producer_id(deadline, bump: false)}
          install(response)
          @v2 = detect_protocol_v2(deadline)
          transition!(:ready)
          self
        end

        def begin_transaction
          init_transactions if @state == :uninitialized
          raise_if_failed!
          raise StateError, "begin_transaction is not allowed in state #{@state}#{state_hint}" unless @state == :ready
          transition!(:in_transaction)
          @partitions.clear
          @new_partitions.clear
          @offsets_added = false
          self
        end

        # Flushes, then asks the coordinator to commit. Raises TransactionAbortableError when a record of the
        # transaction failed (nothing is committed: abort and start over). `timeout` bounds the whole call; after
        # WaitTimeoutError the state is :committing and the call can be repeated.
        def commit_transaction(timeout: nil)
          raise_if_failed!
          case @state
          when :in_transaction then transition!(:committing)
          when :committing then nil
          else raise StateError, "commit_transaction is not allowed in state #{@state}#{state_hint}"
          end
          deadline = deadline_for(timeout)
          @accumulator.seal_all
          target = @accumulator.last_serial
          @accumulator.wait_settled(timeout: remaining(deadline), upto: target, also: -> {@state != :committing})
          raise_if_failed!
          guarded(abortable: true) {end_transaction(true, deadline)}
          self
        end

        # Throws away what was not sent yet, waits for what is in flight, then asks the coordinator to abort. After
        # a failure that left sequence numbers unclear the producer's epoch is bumped. `timeout` as for commit.
        def abort_transaction(timeout: nil)
          raise @error if @state == :fatal_error
          case @state
          when :in_transaction, :abortable_error then transition!(:aborting)
          when :aborting then nil
          else raise StateError, "abort_transaction is not allowed in state #{@state}#{state_hint}"
          end
          deadline = deadline_for(timeout)
          @new_partitions.clear
          wait_adding(deadline)
          discard_buffered(deadline)
          guarded {end_transaction(false, deadline)}
          self
        end

        # Adds the consumed `offsets` ({TopicPartition or [topic, partition] => next offset to read}) of the consumer
        # group `group_metadata` (Consumer#group_metadata) to the open transaction: they are committed with it and
        # become visible only when it commits. AddOffsetsToTxn to the transaction coordinator, then TxnOffsetCommit to
        # the group coordinator.
        def send_offsets(offsets, group_metadata, timeout: nil)
          raise_if_failed!
          raise StateError, "send_offsets_to_transaction is not allowed in state #{@state}#{state_hint}" unless @state == :in_transaction
          raise ArgumentError, "group_metadata must be a GroupMetadata (Consumer#group_metadata)" unless group_metadata.is_a?(GroupMetadata)
          offsets = normalize_offsets(offsets)
          return self if offsets.empty?
          deadline = deadline_for(timeout)
          guarded(abortable: true) do
            if @v2
              @offsets_added = true # TxnOffsetCommit v5 starts the transaction at the coordinator itself
            else
              add_offsets(group_metadata.group_id, deadline)
            end
            commit_offsets(offsets, group_metadata, deadline)
          end
          self
        end

        # ---- what the producer asks while buffering and sending ----

        # Raised for a record that may not be produced now: outside a transaction, or after the transaction failed.
        def check_can_produce!
          return if @state == :in_transaction
          raise @error if @state == :fatal_error
          raise @abortable if @state == :abortable_error
          raise StateError, "a transactional producer can only produce inside a transaction (call begin_transaction; " \
            "state: #{@state})"
        end

        # A record went to the partition: it has to be registered with the coordinator before anything is sent to it.
        def add_partition(topic, partition)
          key = [topic, partition]
          if @v2 # the broker adds the partition when the Produce v12 reaches it
            @partitions << key
            return @wake.call
          end
          return if @partitions.include?(key) || @new_partitions.key?(key) || @adding.include?(key)
          @new_partitions[key] = true
          @wake.call
        end

        # Whether the Sender may send batches of the partition.
        def partition_ready?(topic, partition)
          (@state == :in_transaction || @state == :committing) && @partitions.include?([topic, partition])
        end

        # Starts (as a child of `parent`) the registration of the new partitions when there are some.
        def start(parent)
          return if @add_task || @new_partitions.empty? || !adding?
          task = parent.async(annotation: "kafka add partitions to transaction") do
            add_partitions
          rescue StandardError => e
            fatal!(Producer.fatal_error("AddPartitionsToTxn failed: #{e.class}: #{e.message}", e))
          ensure
            @add_task = nil
            @changed.signal
            @wake.call
          end
          @add_task = task if task.alive? # a child that finished eagerly has already cleared the slot
        end

        # A batch failed for good (delivery timeout, a broker error, ...): the transaction cannot commit.
        def batch_failed(error)
          return unless @state == :in_transaction || @state == :committing
          case error
          when ProducerFatalError, ClosedError, TransactionAbortedError, TransactionAbortableError then nil
          when KafkaError
            # A record the broker rejected (INVALID_RECORD, MESSAGE_TOO_LARGE, ...) only invalidates its transaction.
            fatal_for_batch?(error) ? classify_failure(error) : abortable!(error)
          else abortable!(error)
          end
        end

        FATAL_BATCH_CODES = (FENCED_CODES + [Code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, Code::CLUSTER_AUTHORIZATION_FAILED]).freeze

        # The producer's sequence numbers can no longer be trusted (a batch of unknown outcome failed, the broker
        # lost the producer id, ...): the transaction has to be aborted and the epoch bumped to start over.
        def sequence_error!(error)
          return if @state == :fatal_error
          @needs_epoch_bump = true
          abortable!(error) if @state == :in_transaction || @state == :committing
          @wake.call
        end

        # Fails the producer's transaction state for good (also called when the producer fails).
        def fatal!(error)
          return @error if @state == :fatal_error
          @state = :fatal_error
          @error = error
          @changed.signal
          @accumulator&.wake_waiters
          @on_fatal.call(error)
          error
        end

        # Releases the coordinator connections.
        def close
          @add_task&.stop
          @coordinator.drop_connection!
          @group_coordinators.each_value(&:drop_connection!)
          @group_coordinators.clear
        end

        private

        # ---- state ----

        def transition!(to)
          raise ArgumentError, "illegal transaction transition #{@state} -> #{to}" unless TRANSITIONS.fetch(@state).include?(to)
          @state = to
          @changed.signal
        end

        def raise_if_failed!
          raise @error if @state == :fatal_error
          raise @abortable if @state == :abortable_error
        end

        def state_hint
          case @state
          when :uninitialized then " (call init_transactions or begin_transaction)"
          when :ready then " (call begin_transaction)"
          when :in_transaction then " (commit or abort the open transaction)"
          else ""
          end
        end

        def fatal_for_batch?(error) = FATAL_BATCH_CODES.include?(error.code)

        def adding? = @state == :in_transaction || @state == :committing

        def abortable!(error)
          return if @state == :abortable_error || !adding?
          @abortable = error_with_cause(TransactionAbortableError, "the transaction cannot be committed: " \
            "#{error.class}: #{error.message} (call abort_transaction)", error)
          @state = :abortable_error
          @changed.signal
          @accumulator&.wake_waiters
          @wake.call
          nil
        end

        # Maps a broker error to fatal / abortable and raises the resulting error. `abortable: false` for the calls
        # that cannot be answered with "abort and start over" (init, abort).
        def guarded(abortable: false)
          yield
        rescue KafkaError => e
          raise classify_failure(e, abortable: abortable)
        end

        # The error to raise for `error`, after moving the state (and the producer) accordingly.
        def classify_failure(error, abortable: true)
          code = error.code
          if FENCED_CODES.include?(code)
            fatal!(fenced_error(error))
          elsif abortable && ABORTABLE_CODES.include?(code)
            @needs_epoch_bump = true if code == Code::UNKNOWN_PRODUCER_ID
            abortable!(error)
            @abortable || error
          else
            fatal!(Producer.fatal_error("transactional producer #{@transactional_id.inspect} failed: #{error.message}", error))
          end
        end

        def fenced_error(cause)
          error_with_cause(ProducerFencedError, "transactional producer #{@transactional_id.inspect} was fenced: " \
            "#{cause.message} (another producer uses the same transactional_id)", cause)
        end

        # An exception of `klass` with `cause` set (`raise` is the only way to set it).
        def error_with_cause(klass, message, cause)
          raise klass, message, cause: cause
        rescue klass => e
          e
        end

        def deadline_for(timeout) = timeout && @config.clock.call + timeout
        def remaining(deadline) = deadline && [deadline - @config.clock.call, 0].max

        def timeout_error(what, last)
          detail = last ? "; last error: #{last.class}: #{last.message}" : ""
          WaitTimeoutError.new("#{what} for transactional id #{@transactional_id.inspect} did not finish in time#{detail}")
        end

        # ---- requests ----

        # Sends the message `build` makes to `coordinator` until it is answered without a retriable error. `code_of`
        # extracts the first error code of the answer (0: none). Transport failures and retriable answers are retried
        # (a moved coordinator is looked up again) until `deadline`; any other error answer is raised as a KafkaError.
        def exchange(coordinator, deadline, what, code_of:, version: nil, &build)
          Retry.until_deadline(deadline, backoff: @config.backoff, classify: Retry::TRANSIENT, clock: @config.clock,
            timeout: ->(last) {timeout_error(what, last)}) do
            coordinator.ensure!(deadline: remaining(deadline))
            response = coordinator.request(build.call, timeout: @config.request_timeout, budget: remaining(deadline),
              version: version && version.call(coordinator, remaining(deadline)))
            code = code_of.call(response)
            unless code.zero?
              coordinator.error_seen(code)
              raise Errors.exception_for(code, what)
            end
            response
          end
        end

        def txn_exchange(deadline, what, code_of: ->(response) {response.error_code}, version: nil, &build)
          exchange(@coordinator, deadline, what, code_of: code_of, version: version, &build)
        end

        PROTOCOL_V2_MIN = 5 # EndTxn and TxnOffsetCommit, the versions of transaction protocol v2
        private_constant :PROTOCOL_V2_MIN

        # The version to speak: v1 caps EndTxn and TxnOffsetCommit at 4, v2 needs 5 or more.
        def protocol_version(request_class)
          lambda do |coordinator, budget|
            if @v2
              version = coordinator.version_for(request_class, budget: budget)
              return version if version >= PROTOCOL_V2_MIN
              raise UnsupportedVersionError, "transaction protocol v2 needs #{request_class.name.split("::").last} " \
                "v#{PROTOCOL_V2_MIN} (negotiated v#{version})"
            end
            coordinator.version_for(request_class, budget: budget, cap: PROTOCOL_V2_MIN - 1)
          end
        end

        # Transaction protocol v2 is used when the coordinator's cluster finalized transaction.version 2 (or more) and
        # the broker speaks the v2 versions of EndTxn and TxnOffsetCommit (and this client may).
        def detect_protocol_v2(deadline)
          versions = @coordinator.broker_versions(budget: remaining(deadline))
          return false if versions.feature_level(TRANSACTION_VERSION_FEATURE) < 2
          [END_TXN, TXN_OFFSET_COMMIT].all? do |request_class|
            broker = versions[request_class::API_KEY]
            broker && [broker.end, ClientVersions.range(request_class::API_KEY).end].min >= PROTOCOL_V2_MIN
          end
        end

        def init_producer_id(deadline, bump:)
          txn_exchange(deadline, "InitProducerId") do
            INIT.new(transactional_id: @transactional_id, transaction_timeout_ms: (@config.transaction_timeout * 1000).to_i,
              producer_id: bump ? @idempotence.id : -1, producer_epoch: bump ? @idempotence.epoch : -1)
          end
        end

        def install(response)
          @idempotence.install(response.producer_id, response.producer_epoch)
          @accumulator.reset_sequences
          @needs_epoch_bump = false
        end

        # ---- AddPartitionsToTxn ----

        def add_partitions
          attempt = 0
          while adding? && !@new_partitions.empty?
            @adding = @new_partitions.keys
            @new_partitions.clear
            begin
              retry_partitions = send_add_partitions(@adding)
            ensure
              @adding = []
            end
            if retry_partitions.empty?
              attempt = 0
            else
              retry_partitions.each {|key| @new_partitions[key] = true}
              sleep(@config.backoff.delay(attempt += 1))
            end
          end
        end

        # One AddPartitionsToTxn round for `keys`; returns the ones to try again (retriable answers).
        def send_add_partitions(keys)
          topics = keys.group_by(&:first).map do |name, group|
            ADD_PARTITIONS::AddPartitionsToTxnTopic.new(name: name, partitions: group.map(&:last))
          end
          response = begin
            @coordinator.ensure!
            @coordinator.request(ADD_PARTITIONS.new(v3_and_below_transactional_id: @transactional_id,
              v3_and_below_producer_id: @idempotence.id, v3_and_below_producer_epoch: @idempotence.epoch,
              v3_and_below_topics: topics), timeout: @config.request_timeout)
          rescue ConnectionError, NoBrokerAvailableError
            return keys # the coordinator is looked up again by the next round
          rescue KafkaError => e
            raise unless e.retriable?
            return keys
          end
          retry_keys = []
          failure = nil
          response.results_by_topic_v3_and_below.each do |topic|
            topic.results_by_partition.each do |result|
              key = [topic.name, result.partition_index]
              code = result.partition_error_code
              if code.zero?
                @partitions << key
                @wake.call
              elsif Errors.for_code(code).retriable?
                @coordinator.error_seen(code)
                retry_keys << key
              else
                failure ||= Errors.exception_for(code, "AddPartitionsToTxn #{key.join("-")}")
              end
            end
          end
          # A partition the answer did not mention is asked again.
          answered = response.results_by_topic_v3_and_below.flat_map {|t| t.results_by_partition.map {|r| [t.name, r.partition_index]}}
          retry_keys.concat(keys - answered - retry_keys)
          fail_partitions(failure) if failure
          retry_keys
        end

        def fail_partitions(error)
          classify_failure(error)
        end

        def wait_adding(deadline)
          done = Waiting.wait(@changed, remaining(deadline)) {@add_task.nil? && @adding.empty?}
          raise timeout_error("abort_transaction", nil) unless done
        end

        # ---- AddOffsetsToTxn / TxnOffsetCommit ----

        def normalize_offsets(offsets)
          raise ArgumentError, "offsets must be a Hash of TopicPartition => offset" unless offsets.is_a?(Hash)
          offsets.to_h do |tp, offset|
            unless offset.is_a?(Integer) && offset >= 0
              raise ArgumentError, "the offset of #{tp.inspect} must be an Integer >= 0 (got #{offset.inspect})"
            end
            [TopicPartition.wrap(tp), offset]
          end
        end

        def add_offsets(group_id, deadline)
          txn_exchange(deadline, "AddOffsetsToTxn") do
            ADD_OFFSETS.new(transactional_id: @transactional_id, producer_id: @idempotence.id,
              producer_epoch: @idempotence.epoch, group_id: group_id)
          end
          @offsets_added = true
        end

        def commit_offsets(offsets, metadata, deadline)
          coordinator = (@group_coordinators[metadata.group_id] ||= Consumer::Group::Coordinator.new(cluster: @cluster,
            group_id: metadata.group_id, settings: @settings))
          pending = offsets
          until pending.empty?
            response = exchange(coordinator, deadline, "TxnOffsetCommit", code_of: ->(_) {0},
              version: protocol_version(TXN_OFFSET_COMMIT)) {txn_offset_commit(pending, metadata)}
            failed = {}
            error = nil
            response.topics.each do |topic|
              topic.partitions.each do |part|
                code = part.error_code
                next if code.zero?
                tp = TopicPartition.new(topic.name, part.partition_index)
                if Errors.for_code(code).retriable?
                  coordinator.error_seen(code)
                  failed[tp] = pending.fetch(tp)
                else
                  error ||= Errors.exception_for(code, "TxnOffsetCommit #{tp}")
                end
              end
            end
            raise error if error
            pending = failed
            sleep(@config.backoff.delay(1)) unless pending.empty?
            raise timeout_error("TxnOffsetCommit", nil) if deadline && !pending.empty? && @config.clock.call >= deadline
          end
        end

        def txn_offset_commit(offsets, metadata)
          topics = offsets.group_by {|tp, _| tp.topic}.map do |name, group|
            TXN_OFFSET_COMMIT::TxnOffsetCommitRequestTopic.new(name: name, partitions: group.map do |tp, offset|
              TXN_OFFSET_COMMIT::TxnOffsetCommitRequestPartition.new(partition_index: tp.partition, committed_offset: offset,
                committed_leader_epoch: -1, committed_metadata: "")
            end)
          end
          TXN_OFFSET_COMMIT.new(transactional_id: @transactional_id, group_id: metadata.group_id,
            producer_id: @idempotence.id, producer_epoch: @idempotence.epoch, generation_id: metadata.generation_id,
            member_id: metadata.member_id.to_s, group_instance_id: metadata.group_instance_id, topics: topics)
        end

        # ---- EndTxn ----

        def discard_buffered(deadline)
          error = TransactionAbortedError.new("the transaction was aborted before the record was sent")
          sequenced = @accumulator.discard_unsent(error)
          unless @accumulator.wait_no_inflight(timeout: remaining(deadline))
            raise timeout_error("abort_transaction", nil)
          end
          sequenced |= @accumulator.discard_unsent(error) # a batch that came back for a retry meanwhile
          @needs_epoch_bump ||= sequenced
        end

        # Ends the transaction at the coordinator (when the broker knows of one: a partition or offsets were added), bumps
        # the epoch after an abort that left sequence numbers unclear, and returns to :ready.
        def end_transaction(commit, deadline)
          if !@partitions.empty? || @offsets_added
            response = txn_exchange(deadline, commit ? "EndTxn (commit)" : "EndTxn (abort)",
              version: protocol_version(END_TXN)) do
              END_TXN.new(transactional_id: @transactional_id, producer_id: @idempotence.id,
                producer_epoch: @idempotence.epoch, committed: commit)
            end
            # v2: the coordinator bumped the epoch (a new producer id when it ran out); the sequences start again
            install(response) if @v2 && response.producer_id != -1
          end
          if !commit && @needs_epoch_bump
            install(init_producer_id(deadline, bump: true))
          end
          @partitions.clear
          @new_partitions.clear
          @offsets_added = false
          @abortable = nil
          transition!(:ready)
        end
      end
    end
  end
end
