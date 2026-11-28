# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../wakeup"

module Async
  module Kafka
    class Consumer
      # The fetch fiber of one broker: asks for the partitions it leads that are ready, one Fetch request at a
      # time, and hands each answer to the Fetcher.
      class BrokerFetcher
        FETCH = Protocol::Messages::FetchRequest
        # What one partition looked like when it was put into a request; answers for a changed `token` are dropped.
        Entry = Struct.new(:state, :token, :offset, :size)

        attr_reader :node_id

        def initialize(fetcher, node_id)
          @fetcher = fetcher
          @node_id = node_id
          @wakeup = Wakeup.new
          @rotation = 0
        end

        def start(parent)
          @task = parent.async(annotation: "kafka fetch #{@node_id}") {run}
          self
        end

        def wake = @wakeup.set
        def stop = @task&.stop

        private

        def run
          until @fetcher.closed?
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
          entries = states.map {|s| Entry.new(s, s.token, s.fetch_offset, s.fetch_size)}
          sent_at = @fetcher.clock
          begin
            connection = @fetcher.cluster.connection(@node_id, purpose: :fetch)
            version = connection.version_for(FETCH)
            response = connection.request(build_request(entries), version: version)
          rescue UnsupportedVersionError => e
            @fetcher.fetch_halted(entries, e)
            return
          rescue Error => e
            @fetcher.fetch_failed(entries, e, sent_at)
            return
          end
          @fetcher.fetch_completed(@node_id, entries, response, sent_at)
        end

        # No fetch sessions (session_id 0 / epoch -1): every request lists its partitions in full.
        def build_request(entries)
          settings = @fetcher.settings
          topics = entries.group_by {|entry| entry.state.topic}.map do |name, group|
            partitions = group.map do |entry|
              FETCH::FetchPartition.new(partition: entry.state.partition,
                current_leader_epoch: entry.state.leader_epoch || -1, fetch_offset: entry.offset,
                last_fetched_epoch: -1, log_start_offset: -1, partition_max_bytes: entry.size)
            end
            FETCH::FetchTopic.new(topic: name, partitions: partitions)
          end
          FETCH.new(max_wait_ms: (settings.fetch_max_wait * 1000).round, min_bytes: settings.fetch_min_bytes,
            max_bytes: settings.fetch_max_bytes, isolation_level: settings.isolation_level, session_id: 0,
            session_epoch: -1, topics: topics, forgotten_topics_data: [], rack_id: "")
        end
      end
    end
  end
end
