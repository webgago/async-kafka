# frozen_string_literal: true

require "async"
require "console"

require_relative "../../errors"
require_relative "../../retry"
require_relative "coordinator"

module Async
  module Kafka
    class Consumer
      module Group
        # The heartbeat fiber of one group generation: one Heartbeat request every `heartbeat_interval`, whatever
        # the application is doing (polling, processing a slow batch, not polling at all). Requests are sent
        # one at a time. It reports to `handler` (the Member):
        #   rebalance!        the group is rebalancing (REBALANCE_IN_PROGRESS): rejoin
        #   lost!(reason)     the generation or member id is gone, or no heartbeat succeeded for `session_timeout`
        #   fatal!(error)     fenced instance id and other errors that cannot be recovered from
        #   orphaned!         the task that owns the consumer is gone: stop without leaving the group
        # After lost! and fatal! the fiber ends; after rebalance! it keeps heartbeating (the member may still run
        # its revoke callbacks, which can take long) until the Member stops it before sending JoinGroup.
        class Heartbeat
          HEARTBEAT = Protocol::Messages::HeartbeatRequest
          MIN_BUDGET = 0.001

          attr_reader :beats, :last_success

          def initialize(coordinator:, settings:, group:, identity:, handler:)
            @coordinator = coordinator
            @settings = settings
            @group = group
            @identity = identity
            @handler = handler
            # The session is real time at the broker: an injected (test) clock must not expire it.
            @clock = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
            @beats = 0
            @stopped = false
          end

          def start(parent)
            @owner = parent
            @task = parent.async(transient: true, annotation: "kafka heartbeat #{@group.group_id}") {run}
            self
          end

          def stop
            @stopped = true
            task = @task
            task.stop if task && !task.equal?(Async::Task.current?)
          end

          private

          def run
            @last_success = @clock.call
            failures = 0
            until @stopped
              sleep(@group.heartbeat_interval) if failures.zero?
              # Transient fibers outlive a stopped parent (async moves them up); a heartbeat must not keep a member
              # of the group alive after the task that owns the consumer is gone.
              return @handler.orphaned! unless Async::Task.current.parent.equal?(@owner)
              if @clock.call - @last_success >= @group.session_timeout
                return @handler.lost!(:session_timeout)
              end
              code = beat
              case code
              when 0
                @last_success = @clock.call
                failures = 0
              when Codes::REBALANCE_IN_PROGRESS
                @last_success = @clock.call
                failures = 0
                @handler.rebalance!
              when Codes::UNKNOWN_MEMBER_ID, Codes::ILLEGAL_GENERATION
                return @handler.lost!(code)
              when Codes::FENCED_INSTANCE_ID
                return @handler.fatal!(Errors.exception_for(code, fence_context))
              when *Codes::COORDINATOR_TROUBLE, :transport
                @coordinator.error_seen(code) unless code == :transport
                # A request that timed out at the session deadline (see #beat) must report the loss now, not after
                # a retry delay.
                return @handler.lost!(:session_timeout) if @clock.call - @last_success >= @group.session_timeout
                failures += 1
                delay = Retry.backoff(failures, @settings.retry_backoff, @settings.retry_backoff_max, 2, 0.2,
                  @settings.random)
                # Not past the end of the session: the next pass reports the loss.
                sleep([delay, [@group.session_timeout - (@clock.call - @last_success), 0].max].min)
              else
                return @handler.fatal!(Errors.exception_for(code, "Heartbeat of group #{@group.group_id.inspect}"))
              end
            end
          rescue StandardError => e
            @handler.fatal!(e)
          end

          def beat
            # The lookup, like the request below, must end when the session does.
            @coordinator.ensure!(attempts: 1, deadline: [@group.session_timeout - (@clock.call - @last_success), 0].max)
            message = HEARTBEAT.new(group_id: @group.group_id, generation_id: @identity.generation,
              member_id: @identity.member_id, group_instance_id: @identity.instance_id)
            timeout = [@settings.request_timeout, @group.session_timeout].min
            # The session is over session_timeout after the last answer, whatever the transport overhead: bound
            # the request (overhead included) by what is left of it, like Java's heartbeat thread does.
            left = @group.session_timeout - (@clock.call - @last_success)
            response = @coordinator.request(message, timeout: timeout, budget: [left, MIN_BUDGET].max)
            @beats += 1
            response.error_code
          rescue ConnectionError, NoBrokerAvailableError => e
            Console.debug(self, "heartbeat of group #{@group.group_id.inspect} failed: #{e.class}: #{e.message}")
            :transport
          rescue KafkaError => e
            raise unless e.retriable?
            Console.debug(self, "heartbeat of group #{@group.group_id.inspect}: #{e.message}")
            :transport
          end

          def fence_context = Codes.fence_message(@group.group_id, @identity.instance_id)
        end
      end
    end
  end
end
