# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../wakeup"

module Async
  module Kafka
    class Consumer
      # The fetch fiber of one broker: asks for the partitions it serves (leads, or is the preferred read replica of) that are ready, one Fetch request at a
      # time, and hands each answer to the Fetcher.
      class BrokerFetcher
        FETCH = Protocol::Messages::FetchRequest
        # What one partition looked like when it was put into a request; answers for a changed `token` are dropped.
        Entry = Struct.new(:state, :token, :offset, :size, :epoch)

        attr_reader :node_id

        def initialize(fetcher, node_id)
          @fetcher = fetcher
          @node_id = node_id
          @wakeup = Wakeup.new
          @rotation = 0
          @throttled_until = nil
          @fetching = false
        end

        def start(parent)
          @task = parent.async(annotation: "kafka fetch #{@node_id}") {run}
          self
        end

        def wake = @wakeup.set
        def stop = @task&.stop
        # Not in the middle of a Fetch request (stopping it would abandon the request and close the connection).
        def idle? = !@fetching

        private

        def run
          until @fetcher.closed?
            wait_out_throttle
            now = @fetcher.clock
            states = @fetcher.fetchable(@node_id, now, @rotation)
            if states.empty?
              @wakeup.wait(@fetcher.idle_timeout(@node_id, now))
              next
            end
            @rotation += 1
            fetch(states)
          end
        rescue StandardError => e
          @fetcher.fatal!(e)
        end

        def fetch(states)
          @fetching = true
          fetch_states(states)
        ensure
          @fetching = false
        end

        def fetch_states(states)
          entries = states.map {|s| Entry.new(s, s.token, s.fetch_offset, s.fetch_size, s.fetch_epoch)}
          sent_at = @fetcher.clock
          begin
            connection = @fetcher.cluster.connection(@node_id, purpose: :fetch, owner: @fetcher)
            version = connection.version_for(FETCH)
            response = connection.request(build_request(entries, version), version: version)
          rescue UnsupportedVersionError => e
            @fetcher.fetch_halted(entries, e)
            return
          rescue Error => e
            @fetcher.fetch_failed(entries, e, sent_at, node_id: @node_id)
            return
          end
          throttle = response.throttle_time_ms
          @throttled_until = @fetcher.clock + throttle / 1000.0 if throttle.positive?
          @fetcher.fetch_completed(@node_id, entries, response, sent_at)
        end

        # The broker asked this client to back off: no further Fetch to it until the throttle time has passed
        # (like the Java client, which treats a throttled node as not ready). Only this broker's fiber sleeps, and
        # stopping the task (close) interrupts the sleep.
        def wait_out_throttle
          return unless @throttled_until
          remaining = @throttled_until - @fetcher.clock
          @throttled_until = nil
          Async::Task.current.sleep(remaining) if remaining.positive?
        end

        # No fetch sessions (session_id 0 / epoch -1): every request lists its partitions in full.
        #
        # `last_fetched_epoch` (v12+, KIP-320) is the leader epoch of the batch before the fetch offset, -1 when not known.
        def build_request(entries, version)
          settings = @fetcher.settings
          topics = entries.group_by {|entry| entry.state.topic}.map do |name, group|
            partitions = group.map do |entry|
              FETCH::FetchPartition.new(partition: entry.state.partition,
                current_leader_epoch: entry.state.leader_epoch || -1, fetch_offset: entry.offset,
                last_fetched_epoch: version >= 12 ? entry.epoch || -1 : -1, log_start_offset: -1, partition_max_bytes: entry.size)
            end
            FETCH::FetchTopic.new(topic: name, partitions: partitions)
          end
          FETCH.new(max_wait_ms: (settings.fetch_max_wait * 1000).round, min_bytes: settings.fetch_min_bytes,
            max_bytes: settings.fetch_max_bytes, isolation_level: settings.isolation_level, session_id: 0,
            session_epoch: -1, topics: topics, forgotten_topics_data: [], rack_id: settings.client_rack || "")
        end
      end
    end
  end
end
