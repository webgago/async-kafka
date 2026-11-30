# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "../../errors"
require_relative "../../retry"
require_relative "../../deadline"
require_relative "../../single_flight"

module Async
  module Kafka
    class Consumer
      module Group
        # Protocol error codes the group code reacts to.
        module Codes
          REQUEST_TIMED_OUT = Errors::Code::REQUEST_TIMED_OUT
          BROKER_NOT_AVAILABLE = Errors::Code::BROKER_NOT_AVAILABLE
          COORDINATOR_LOAD_IN_PROGRESS = Errors::Code::COORDINATOR_LOAD_IN_PROGRESS
          COORDINATOR_NOT_AVAILABLE = Errors::Code::COORDINATOR_NOT_AVAILABLE
          NOT_COORDINATOR = Errors::Code::NOT_COORDINATOR
          ILLEGAL_GENERATION = Errors::Code::ILLEGAL_GENERATION
          INCONSISTENT_GROUP_PROTOCOL = Errors::Code::INCONSISTENT_GROUP_PROTOCOL
          INVALID_TOPIC_EXCEPTION = Errors::Code::INVALID_TOPIC_EXCEPTION
          TOPIC_AUTHORIZATION_FAILED = Errors::Code::TOPIC_AUTHORIZATION_FAILED
          UNKNOWN_MEMBER_ID = Errors::Code::UNKNOWN_MEMBER_ID
          REBALANCE_IN_PROGRESS = Errors::Code::REBALANCE_IN_PROGRESS
          UNSTABLE_OFFSET_COMMIT = Errors::Code::UNSTABLE_OFFSET_COMMIT
          FENCED_INSTANCE_ID = Errors::Code::FENCED_INSTANCE_ID
          MEMBER_ID_REQUIRED = Errors::Code::MEMBER_ID_REQUIRED
          UNSUPPORTED_VERSION = Errors::Code::UNSUPPORTED_VERSION
          GROUP_ID_NOT_FOUND = Errors::Code::GROUP_ID_NOT_FOUND
          UNKNOWN_TOPIC_ID = Errors::Code::UNKNOWN_TOPIC_ID
          FENCED_MEMBER_EPOCH = Errors::Code::FENCED_MEMBER_EPOCH
          UNRELEASED_INSTANCE_ID = Errors::Code::UNRELEASED_INSTANCE_ID
          UNSUPPORTED_ASSIGNOR = Errors::Code::UNSUPPORTED_ASSIGNOR
          INVALID_REGULAR_EXPRESSION = Errors::Code::INVALID_REGULAR_EXPRESSION
          STALE_MEMBER_EPOCH = Errors::Code::STALE_MEMBER_EPOCH

          def self.fence_message(group_id, instance_id)
            "group #{group_id.inspect}: the group instance id #{instance_id.inspect} is used by another consumer, " \
              "so this one was fenced and cannot continue"
          end

          # The coordinator moved or is not ready: look it up again, then retry.
          COORDINATOR_TROUBLE = [COORDINATOR_NOT_AVAILABLE, NOT_COORDINATOR, COORDINATOR_LOAD_IN_PROGRESS].freeze
          # The member's place in the group is gone (or the group is moving on without it).
          MEMBERSHIP = [ILLEGAL_GENERATION, UNKNOWN_MEMBER_ID, REBALANCE_IN_PROGRESS, FENCED_INSTANCE_ID,
            FENCED_MEMBER_EPOCH, STALE_MEMBER_EPOCH].freeze
        end

        # Finds and remembers the group coordinator (FindCoordinator) and talks to it over the `:group` connection
        # of its node. Lookups are single-flight: while one runs, every other caller waits for its result. A lookup
        # retries retriable failures with jittered backoff and never spins; anything else (authorization, ...)
        # is raised.
        class Coordinator
          FIND = Protocol::Messages::FindCoordinatorRequest
          GROUP_KEY = 0
          TRANSACTION_KEY = 1

          attr_reader :group_id, :node_id

          # `group_id` is the key to look up: a group id, or with `key_type: TRANSACTION_KEY` a transactional id (the
          # coordinator of a transactional producer).
          def initialize(cluster:, group_id:, settings:, key_type: GROUP_KEY)
            @cluster = cluster
            @group_id = group_id
            @key_type = key_type
            @what = key_type == TRANSACTION_KEY ? "transactional id #{group_id.inspect}" : "group #{group_id.inspect}"
            @settings = settings
            @logger = settings.logger
            @node_id = nil
            @connection = nil
            @flight = nil
            @lookups = 0
          end

          # How many FindCoordinator lookups completed (for tests and diagnostics).
          attr_reader :lookups

          def known? = !@node_id.nil?

          # The coordinator's node id, looking it up if needed. `attempts` (nil: until it works) and `deadline`
          # (seconds) bound the lookup. `abandon` (a callable, e.g. "the consumer closed") ends the lookup with its
          # last error as soon as it answers true, instead of redialling until the deadline.
          def ensure!(attempts: nil, deadline: nil, abandon: nil)
            return @node_id if @node_id
            return wait_for(@flight, deadline) if @flight
            lookup(attempts, deadline, abandon)
          end

          # Forget the coordinator (if it is still `node_id`) so the next call looks it up again.
          def invalidate!(node_id = @node_id)
            @node_id = nil if node_id && node_id == @node_id
          end

          # Closes this coordinator's connection, failing whatever is in flight on it (a JoinGroup that nobody
          # waits for any more would otherwise hold up the requests behind it). The connection belongs to this
          # coordinator alone, so other consumers of the same cluster are not affected; the next request dials again.
          def drop_connection!
            @connection = nil
            @cluster.close_owner_connections(self)
          end

          # The version the coordinator's broker speaks for `request_class`. The checkout (dial, ApiVersions) is
          # bounded by `budget` seconds when given.
          def version_for(request_class, budget: nil, cap: nil)
            negotiating(budget) {|conn| conn.version_for(request_class, cap: cap)}
          end

          # The BrokerVersions (API ranges and finalized features) of the coordinator's broker.
          def broker_versions(budget: nil)
            negotiating(budget, &:broker_versions)
          end

          # Sends `message` to the coordinator (which must be known). Transport failures forget the coordinator.
          # `budget` caps the whole call: the connection checkout (dial, handshake) and the request, transport
          # overhead included (see Connection#request).
          def request(message, timeout: nil, version: nil, budget: nil)
            node = @node_id or raise Errors.exception_for(Codes::COORDINATOR_NOT_AVAILABLE,
              "the coordinator of #{@what} is not known (it moved while the request was prepared)")
            limit = budget && Deadline.now + budget
            conn = Deadline.within(budget, "connecting to the coordinator of #{@what} exceeded #{budget}s") do
              connection(node)
            end
            conn.request(message, version: version, timeout: timeout, budget: limit && limit - Deadline.now)
          # Not `rescue Error` + transient?: the COORDINATOR_NOT_AVAILABLE raised above (a retriable KafkaError) is not a
          # transport failure and must not invalidate the coordinator again.
          rescue ConnectionError, NoBrokerAvailableError
            invalidate!(node)
            raise
          end

          # The broker answered with `code` that means "ask someone else": forget the coordinator.
          def error_seen(code)
            invalidate! if [Codes::NOT_COORDINATOR, Codes::COORDINATOR_NOT_AVAILABLE].include?(code)
          end

          private

          # Dials the coordinator (bounded by `budget`) and yields its connection. A transport failure forgets the
          # coordinator, like a failed request does, so the retry looks it up again instead of dialing a dead node.
          def negotiating(budget)
            node = @node_id
            Deadline.within(budget, "negotiating the version with the coordinator of #{@what} " \
              "exceeded #{budget}s") {yield connection}
          rescue ConnectionError, NoBrokerAvailableError
            invalidate!(node)
            raise
          end

          # Joins a lookup another fiber started (which may retry for much longer than `deadline` allows).
          def wait_for(flight, deadline)
            flight.wait(deadline) do
              raise Errors.exception_for(Codes::COORDINATOR_NOT_AVAILABLE,
                "still looking up the coordinator of #{@what} after #{deadline}s")
            end
          end

          def connection(node = @node_id)
            @connection = begin
              @cluster.connection(node, purpose: :group, owner: self)
            rescue KafkaError => e
              raise unless e.code == Codes::BROKER_NOT_AVAILABLE # the node is not in the metadata we have: refresh once
              @cluster.refresh_metadata!(force: true)
              @cluster.connection(node, purpose: :group, owner: self)
            end
          end

          def lookup(attempts, deadline, abandon = nil)
            flight = @flight = SingleFlight.new
            done = false
            limit = deadline && Deadline.now + deadline # real time, for the checkouts and requests of find_once
            # The retry loop compares its deadline with the settings clock (injectable), so it gets one on that clock.
            loop_limit = deadline && @settings.clock.call + deadline
            begin
              node = Retry.until_deadline(loop_limit, backoff: Retry::Backoff.from(@settings), classify: lookup_classifier(attempts, abandon),
                clock: @settings.clock,
                on_retry: ->(error, attempt, delay) {lookup_retry(error, attempt, delay, limit)}) {find_once(limit)}
              @node_id = node
              @lookups += 1
              done = true
              flight.finish(value: node)
              node
            rescue StandardError => e
              done = true
              flight.finish(error: e)
              raise
            ensure
              flight.finish(error: Error.new("looking up the coordinator of #{@what} was interrupted")) unless done
              @flight = nil
            end
          end

          # Which lookup failures are tried again: the broker's retriable answers, and (the lookup is idempotent)
          # connection failures after the request was sent. Anything else is raised as it is, as is the failure of the
          # last of `attempts` attempts (nil: no limit), and any failure once `abandon` says so.
          def lookup_classifier(attempts, abandon = nil)
            lambda do |error, attempt|
              return :raise if attempts && attempt >= attempts
              return :raise if abandon&.call
              retry_worthy = error.respond_to?(:retriable?) && error.retriable? ||
                error.respond_to?(:maybe_delivered?) && error.maybe_delivered?
              retry_worthy ? :retry : :raise
            end
          end

          # The refresh between two attempts counts against the lookup's deadline (`limit`) like the attempts do.
          def lookup_retry(error, _attempt, _delay, limit = nil)
            @logger.debug(self, "coordinator lookup for #{@what} failed: #{error.class}: #{error.message}")
            return unless error.is_a?(NoBrokerAvailableError)
            begin
              Deadline.within(left(limit), "refreshing the metadata for the coordinator lookup of #{@what}") do
                @cluster.refresh_metadata!(force: true)
              end
            # Not `rescue Error` + transient?: a retriable KafkaError from the refresh must still propagate.
            rescue ConnectionError, NoBrokerAvailableError
              nil # includes Deadline::Exceeded: Retry.until_deadline sees the spent deadline and stops
            end
          end

          # `limit` (a Deadline.now reading, or nil) is the end of the caller's deadline: the checkout and the
          # request of every broker tried stay inside it.
          def find_once(limit = nil)
            brokers = Deadline.within(left(limit), "looking up the coordinator of #{@what}: metadata") do
              @cluster.brokers
            end
            failures = []
            brokers.each do |broker|
              conn = Deadline.within(left(limit), "connecting to #{broker.address} for the coordinator lookup") do
                # Owned, like every other connection of this coordinator: abandoning the lookup (the consumer
                # closes) closes this socket only, never a connection other users of the cluster share.
                @cluster.connection(broker.node_id, purpose: :group, owner: self)
              end
              version = conn.version_for(FIND)
              # v4+ carries the keys in coordinator_keys, older versions in key (the codec refuses the other one).
              request = if version >= 4
                FIND.new(key_type: @key_type, coordinator_keys: [@group_id])
              else
                FIND.new(key: @group_id, key_type: @key_type)
              end
              response = conn.request(request, version: version, budget: left(limit))
              return coordinator_from(response, version)
            rescue ConnectionError => e
              failures << [broker.address, e]
            end
            raise NoBrokerAvailableError.new(failures)
          end

          def left(limit) = limit && limit - Deadline.now

          def coordinator_from(response, version)
            entry = version >= 4 ? response.coordinators.find {|c| c.key == @group_id} : response
            raise Errors.exception_for(Codes::COORDINATOR_NOT_AVAILABLE, "FindCoordinator for #{@what}: no answer for the group") unless entry
            code = entry.error_code
            Errors.raise_for(code, "FindCoordinator for #{@what}")
            entry.node_id
          end
        end
      end
    end
  end
end
