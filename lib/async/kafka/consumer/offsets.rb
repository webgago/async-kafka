# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../retry"

module Async
  module Kafka
    class Consumer
      # ListOffsets: one request to one broker (`request`, used by the fetcher's resets) and leader-routed lookups
      # with retries for the public helpers (`lookup`).
      class Offsets
        LIST = Protocol::Messages::ListOffsetsRequest
        EARLIEST = -2
        LATEST = -1

        # What a broker answered for one partition. `offset` is -1 when no record matches a timestamp.
        Result = Data.define(:offset, :timestamp, :leader_epoch, :error_code)

        # The answer to Consumer#offsets_for_times for one partition.
        OffsetAndTimestamp = Data.define(:offset, :timestamp, :leader_epoch)

        def initialize(cluster, isolation_level:, request_timeout:, retry_backoff:, retry_backoff_max:, api_timeout:,
          clock:, random:)
          @cluster = cluster
          @isolation_level = isolation_level
          @request_timeout = request_timeout
          @retry_backoff = retry_backoff
          @retry_backoff_max = retry_backoff_max
          @api_timeout = api_timeout
          @clock = clock
          @random = random
        end

        # One ListOffsets request to `node_id`. `targets` is {[topic, partition] => [timestamp, leader_epoch]}.
        # Returns {[topic, partition] => Result}. Raises ConnectionError and friends. `budget` (seconds) caps the
        # whole request, transport overhead included (see Connection#request).
        def request(node_id, targets, budget: nil)
          connection = @cluster.connection(node_id, purpose: :normal)
          topics = targets.group_by {|(topic, _), _| topic}.map do |name, entries|
            partitions = entries.map do |(_, partition), (timestamp, epoch)|
              LIST::ListOffsetsPartition.new(partition_index: partition, current_leader_epoch: epoch || -1,
                timestamp: timestamp)
            end
            LIST::ListOffsetsTopic.new(name: name, partitions: partitions)
          end
          message = LIST.new(replica_id: -1, isolation_level: @isolation_level, topics: topics, timeout_ms: 0)
          response = connection.request(message, version: connection.version_for(LIST), timeout: @request_timeout,
            budget: budget)
          results = {}
          response.topics.each do |topic|
            topic.partitions.each do |p|
              results[[topic.name, p.partition_index]] = Result.new(offset: p.offset, timestamp: p.timestamp,
                leader_epoch: p.leader_epoch, error_code: p.error_code)
            end
          end
          results
        end

        # Looks up {[topic, partition] => timestamp} on the partition leaders, retrying retriable failures with
        # backoff (and a metadata refresh) for up to `api_timeout` seconds. Returns {tp => Result}; raises the
        # broker's error for a non-retriable code, or the last retriable error once time is up.
        def lookup(timestamps)
          pending = timestamps.dup
          results = {}
          deadline = @clock.call + @api_timeout
          attempt = 0
          until pending.empty?
            last_error = nil
            group_by_leader(pending) do |node_id, targets, error|
              if error
                last_error = error
                next
              end
              # One absolute deadline: a request never outlives what is left of api_timeout.
              remaining = deadline - @clock.call
              if remaining <= 0
                last_error ||= Error.new("ListOffsets did not complete within #{@api_timeout}s")
                next
              end
              begin
                answers = request(node_id, targets.to_h {|tp| [tp, [pending.fetch(tp), nil]]}, budget: remaining)
              rescue ConnectionError, NoBrokerAvailableError => e
                last_error = e
                next
              end
              targets.each do |tp|
                answer = answers[tp]
                if answer.nil?
                  last_error = Errors.exception_for(3, "ListOffsets for #{tp.join("-")}: the broker did not answer for it")
                elsif answer.error_code.zero?
                  results[tp] = answer
                  pending.delete(tp)
                else
                  error = Errors.exception_for(answer.error_code, "ListOffsets for #{tp.join("-")}")
                  raise error unless error.retriable?
                  last_error = error
                end
              end
            end
            break if pending.empty?
            attempt += 1
            delay = Retry.backoff(attempt, @retry_backoff, @retry_backoff_max, 2, 0.2, @random)
            if @clock.call + delay > deadline
              raise last_error || Error.new("ListOffsets did not complete within #{@api_timeout}s")
            end
            refresh(pending.keys.map(&:first).uniq)
            sleep(delay)
          end
          results
        end

        private

        # Yields (node_id, [tp, ...], nil) per leader, or (nil, nil, error) for partitions without a known leader.
        def group_by_leader(pending)
          by_node = Hash.new {|h, k| h[k] = []}
          pending.each_key do |tp|
            by_node[@cluster.leader_for(*tp).node_id] << tp
          rescue Error => e
            yield nil, nil, e
          end
          by_node.each {|node_id, tps| yield node_id, tps, nil}
        end

        def refresh(topics)
          @cluster.refresh_metadata!(topics: topics, force: true)
        rescue ConnectionError, NoBrokerAvailableError
          nil
        end
      end
    end
  end
end
