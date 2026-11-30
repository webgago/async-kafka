# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../wakeup"
require_relative "fetch_session"

module Async
  module Kafka
    class Consumer
      # The fetch fiber of one broker: asks for the partitions it serves (leads, or is the preferred read replica of) that are ready, one Fetch request at a
      # time per connection, and hands each answer to the Fetcher.
      #
      # A Kafka broker answers the requests of one connection strictly in order, so a partition that becomes ready
      # while a long poll is outstanding (just assigned, resumed, its buffer drained) would wait for that poll to
      # end (up to fetch_max_wait). It is therefore fetched at once on a second connection (a second "lane"). Each
      # connection still carries one Fetch at a time, and a partition is never in two outstanding Fetches: the
      # partitions of a running lane are left out of the next request.
      class BrokerFetcher
        FETCH = Protocol::Messages::FetchRequest
        TOPIC_IDS_FROM = 13
        SESSIONS_FROM = 7
        # What one partition looked like when it was put into a request; answers for a changed `token` are dropped.
        Entry = Struct.new(:state, :token, :offset, :size, :epoch, :topic_id)

        # Fetch connections per broker: lane 0 is the Fetcher's own, lane 1 belongs to `side_owner`.
        LANES = 2

        attr_reader :node_id, :side_owner

        def initialize(fetcher, node_id)
          @fetcher = fetcher
          @node_id = node_id
          @wakeup = Wakeup.new
          @rotation = 0
          @throttled_until = nil
          @busy = Array.new(LANES, false) # lane => a Fetch is outstanding on its connection
          @in_flight = {} # TopicPartition => true: the partitions of the outstanding Fetches (by tp: a revoked and re-added partition
          # is a new state, but must not be asked for again while the old request is on the broker)
          @side_owner = Object.new
          @sessions = Array.new(LANES) {FetchSession.new} # lane => the fetch session of its connection (KIP-227)
        end

        def start(parent)
          @task = parent.async(annotation: "kafka fetch #{@node_id}") {run}
          self
        end

        def wake = @wakeup.set
        # Not in the middle of a Fetch request (stopping it would abandon the request and close the connection).
        def idle? = @in_flight.empty?

        # Tells the broker to drop the fetch sessions of this fetcher (best effort, each bounded by half a second). A
        # lane that is idle writes the request on its own connection and does not wait for the answer (the connection
        # is closed right after). A lane with a Fetch outstanding cannot use its connection (the broker reads the next
        # request of a connection only after it answered), so another open connection to the same broker is used and
        # its answer awaited; without one the session is left to expire on the broker.
        def close_sessions
          @sessions.each_with_index do |session, lane|
            plan = session.closing_plan or next
            own = session.connection
            if own && !own.closed? && !@busy[lane]
              send_close(own, plan, session.version, wait: false)
            elsif (other = spare_connection)
              send_close(other, plan, other.version_for(FETCH), wait: true)
            end
            session.drop!
          rescue StandardError => e
            @fetcher.logger.debug(self, "closing the fetch session of node #{@node_id} failed: #{e.class}: #{e.message}")
          end
        end

        # Stops the fibers and closes the second lane's connection (the Fetcher closes the first lane's).
        def stop
          close_sessions
          @task&.stop
          @fetcher.cluster.close_owner_connection(@node_id, :fetch, @side_owner)
        end

        private

        def run
          until @fetcher.closed?
            wait_out_throttle
            now = @fetcher.clock
            lane = @busy.index(false)
            states = lane ? @fetcher.fetchable(@node_id, now, @rotation).reject {|s| @in_flight.key?(s.tp)} : []
            if states.empty?
              # Also woken when a Fetch ends, to look at what became ready meanwhile.
              @wakeup.wait(lane ? @fetcher.idle_timeout(@node_id, now) : nil)
              next
            end
            @rotation += 1
            start_fetch(lane, states)
          end
        rescue StandardError => e
          @fetcher.fatal!(e)
        end

        # Runs the Fetch in its own fiber so that the loop can start another one on the free lane.
        def start_fetch(lane, states)
          @busy[lane] = true
          tps = states.map(&:tp)
          states.each {|s| @in_flight[s.tp] = true}
          Async::Task.current.async(annotation: "kafka fetch #{@node_id}.#{lane}") do
            fetch_states(states, lane)
          rescue StandardError => e
            @fetcher.fatal!(e)
          ensure
            @busy[lane] = false
            tps.each {|tp| @in_flight.delete(tp)}
            @wakeup.set
          end
        end

        def fetch_states(states, lane)
          entries = states.map {|s| Entry.new(s, s.token, s.fetch_offset, s.fetch_size, s.fetch_epoch)}
          sent_at = @fetcher.clock
          begin
            connection = @fetcher.cluster.connection(@node_id, purpose: :fetch, owner: lane.zero? ? @fetcher : @side_owner)
            version = connection.version_for(FETCH)
            entries = with_topic_ids(entries, sent_at) if version >= TOPIC_IDS_FROM
            return if entries.empty?
            response = exchange(@sessions[lane], connection, entries, version)
          rescue UnsupportedVersionError => e
            @fetcher.fetch_halted(entries, e)
            return
          rescue Error => e
            @sessions[lane].reset!
            @fetcher.fetch_failed(entries, e, sent_at, node_id: @node_id)
            return
          rescue Exception # the fiber was stopped in the middle of a request: the broker's idea of the session is unknown
            @sessions[lane].reset!
            raise
          end
          throttle = response.throttle_time_ms
          @throttled_until = @fetcher.clock + throttle / 1000.0 if throttle.positive?
          @fetcher.fetch_completed(@node_id, entries, response, sent_at)
        end

        # Sends the request for `entries`. With sessions (v7+ and the `fetch_sessions` option) it is a full one or the
        # difference to the session of this connection; an answer that says the session is gone or out of step is
        # answered at once with a full request (never more than once: then the answer is handed on as it is).
        def exchange(session, connection, entries, version)
          unless @fetcher.settings.fetch_sessions && version >= SESSIONS_FROM
            return connection.request(build_request(FetchSession::Plan.new(0, FetchSession::FINAL_EPOCH, entries, [], true), version), version: version)
          end
          tries = 0
          loop do
            session.bind(connection, version)
            plan = session.plan(entries)
            response = connection.request(build_request(plan, version), version: version)
            tries += 1
            return response if session.complete(plan, response) || tries > 1
          end
        end

        def send_close(connection, plan, version, wait:)
          request = build_request(plan, version)
          request.max_wait_ms = 0
          connection.request(request, version: version, response: wait, budget: 0.5)
        end

        # An open connection to this broker that none of the fetch lanes uses.
        def spare_connection
          @fetcher.cluster.connections.find do |c|
            c.node_id == @node_id && !c.closed? && @sessions.none? {|s| s.connection.equal?(c)}
          end
        end

        # Fetch v13+ (KIP-516) names topics by id. The id comes from the cached Metadata (a Metadata answer from a
        # broker that supports Fetch v13 always carries ids). A partition whose topic has no id there is not sent:
        # it fails like UNKNOWN_TOPIC_ID, which asks for fresh metadata. A topic that was deleted and created again
        # has a new id; the broker answers UNKNOWN_TOPIC_ID (or INCONSISTENT_TOPIC_ID) to the old one, the answer
        # refreshes the metadata, and the next request carries the new id.
        def with_topic_ids(entries, sent_at)
          metadata = @fetcher.cluster.cached_metadata
          missing = []
          entries.each do |entry|
            id = metadata&.topics&.[](entry.state.topic)&.topic_id
            if id.nil? || id == Protocol::Message::ZERO_UUID
              missing << entry
            else
              entry.topic_id = id
            end
          end
          return entries if missing.empty?
          error = Errors.exception_for(Errors::Code::UNKNOWN_TOPIC_ID, "no topic id is known for #{missing.map {|e| e.state.topic}.uniq.join(", ")}")
          @fetcher.fetch_failed(missing, error, sent_at, node_id: @node_id)
          entries - missing
        end

        # The broker asked this client to back off: no further Fetch to it until the throttle time has passed
        # (like the Java client, which treats a throttled node as not ready). Only this broker's fiber sleeps, and
        # stopping the task (close) interrupts the sleep.
        def wait_out_throttle
          while @throttled_until
            remaining = @throttled_until - @fetcher.clock
            @throttled_until = nil
            return unless remaining.positive?
            Async::Task.current.sleep(remaining)
            # an answer of the other lane may have extended the throttle meanwhile: look again
          end
        end

        # `plan` is a FetchSession::Plan: the partitions to send (all of them, or only what changed in a session),
        # the ones to forget, and the session id and epoch (0 / -1: no session).
        #
        # `last_fetched_epoch` (v12+, KIP-320) is the leader epoch of the batch before the fetch offset, -1 when not known.
        def build_request(plan, version)
          settings = @fetcher.settings
          by_id = version >= TOPIC_IDS_FROM
          topics = plan.entries.group_by {|entry| entry.state.topic}.map do |name, group|
            partitions = group.map do |entry|
              FETCH::FetchPartition.new(partition: entry.state.partition,
                current_leader_epoch: entry.state.leader_epoch || -1, fetch_offset: entry.offset,
                last_fetched_epoch: version >= 12 ? entry.epoch || -1 : -1, log_start_offset: -1, partition_max_bytes: entry.size)
            end
            by_id ? FETCH::FetchTopic.new(topic_id: group.first.topic_id, partitions: partitions) : FETCH::FetchTopic.new(topic: name, partitions: partitions)
          end
          forgotten = plan.forgotten.group_by {|rec| by_id ? rec.topic_id : rec.topic}.map do |name, group|
            partitions = group.map(&:partition)
            by_id ? FETCH::ForgottenTopic.new(topic_id: name, partitions: partitions) : FETCH::ForgottenTopic.new(topic: name, partitions: partitions)
          end
          FETCH.new(max_wait_ms: (settings.fetch_max_wait * 1000).round, min_bytes: settings.fetch_min_bytes,
            max_bytes: settings.fetch_max_bytes, isolation_level: settings.isolation_level, session_id: plan.session_id,
            session_epoch: plan.epoch, topics: topics, forgotten_topics_data: forgotten, rack_id: settings.client_rack || "")
        end
      end
    end
  end
end
