# frozen_string_literal: true

require_relative "../errors"

module Async
  module Kafka
    class Consumer
      # The client side of one incremental fetch session (KIP-227) on one broker connection.
      #
      # A session is the broker's memory of the partitions of the last requests of this connection. The first request
      # is a full one (session epoch 0) and asks the broker to create a session; the answer carries its id. From then on
      # a request carries only the partitions whose parameters changed since the session last saw them (a new one, a
      # new fetch offset, size or epoch) and, in `forgotten_topics_data`, those that are no longer wanted, and the broker
      # answers only for partitions that have news (records, an error, a changed high watermark or log start offset).
      # A partition that is missing from an answer therefore has nothing new: it is not empty and it is not lost.
      #
      # The session epoch counts the requests; the broker refuses a request out of order (INVALID_FETCH_SESSION_EPOCH)
      # and one for a session it dropped (FETCH_SESSION_ID_NOT_FOUND). Both start over with a full request.
      #
      # One request at a time per session (the caller guarantees it), and the state is only committed from the answer
      # (`complete`), so a request that failed leaves it as it was until `reset!`.
      class FetchSession
        INITIAL_EPOCH = 0
        FINAL_EPOCH = -1
        MAX_EPOCH = 2**31 - 1
        # Answers that say the session is gone or out of step: the next request is a full one again.
        SESSION_ERRORS = [
          Errors::Code::FETCH_SESSION_ID_NOT_FOUND, Errors::Code::INVALID_FETCH_SESSION_EPOCH,
          Errors::Code::FETCH_SESSION_TOPIC_ID_ERROR
        ].freeze

        # What one request is made of: `entries` to send, `forgotten` (Rec) to drop, `full` when it lists everything.
        Plan = Struct.new(:session_id, :epoch, :entries, :forgotten, :full)
        # What the session remembers about a partition.
        Rec = Struct.new(:topic, :topic_id, :partition, :params)

        attr_reader :id, :epoch, :connection, :version

        def initialize
          @id = 0
          @epoch = INITIAL_EPOCH
          @recs = {}
          @closing = nil # the id of a session to close with the next (full) request
          @connection = nil
        end

        def active? = @id != 0
        def size = @recs.size

        # Ties the session to the connection it runs on (a new connection means the old session's epoch is unknown: the
        # old one is closed by the next request and a new one is made) and to the Fetch version.
        def bind(connection, version)
          reset! unless @connection.equal?(connection) && @version == version
          @connection = connection
          @version = version
        end

        # The request for `entries` (BrokerFetcher::Entry): the whole set when no session runs, else the difference to
        # what the session remembers.
        def plan(entries)
          if @closing
            return Plan.new(@closing, FINAL_EPOCH, entries, [], true)
          elsif @id == 0
            return Plan.new(0, INITIAL_EPOCH, entries, [], true)
          end
          wanted = {}
          changed = entries.select do |entry|
            wanted[key(entry)] = true
            @recs[key(entry)]&.params != params(entry)
          end
          Plan.new(@id, @epoch, changed, @recs.reject {|k, _| wanted.key?(k)}.values, false)
        end

        # Takes the answer to a request made from `plan` into the session. Returns false when the answer says the session
        # is gone (the caller sends the request again, now as a full one).
        def complete(plan, response)
          if SESSION_ERRORS.include?(response.error_code)
            drop!
            return false
          end
          if !response.error_code.zero?
            plan.epoch == FINAL_EPOCH ? drop! : reset!
          elsif plan.epoch == FINAL_EPOCH
            drop! # closed: the next request asks for a new session
          elsif plan.full
            start(plan, response.session_id)
          elsif response.session_id == @id
            plan.forgotten.each {|rec| @recs.delete([rec.topic_id || rec.topic, rec.partition])}
            plan.entries.each {|entry| @recs[key(entry)] = rec(entry)}
            @epoch = @epoch == MAX_EPOCH ? 1 : @epoch + 1
          else
            drop! # another session id than ours: out of step
            return false
          end
          true
        end

        # A request failed or was abandoned: what the broker saw is not known. The session is closed by the next
        # request (a full one that names it with the final epoch) and a new one is started after it.
        def reset!
          @closing = @id if @id != 0
          @id = 0
          @epoch = INITIAL_EPOCH
          @recs.clear
        end

        # The request that closes the session (nil: none is open).
        def closing_plan
          id = @id != 0 ? @id : @closing
          Plan.new(id, FINAL_EPOCH, [], [], true) if id
        end

        # The broker closed the session (or never had it): the next request asks for a new one.
        def drop!
          @id = 0
          @epoch = INITIAL_EPOCH
          @closing = nil
          @recs.clear
        end

        private

        def start(plan, session_id)
          @recs.clear
          return if session_id == 0 # the broker made no session (its cache is full): full requests go on
          @id = session_id
          @epoch = INITIAL_EPOCH + 1
          plan.entries.each {|entry| @recs[key(entry)] = rec(entry)}
        end

        def key(entry) = [entry.topic_id || entry.state.topic, entry.state.partition]
        def params(entry) = [entry.offset, entry.size, entry.state.leader_epoch, entry.epoch].freeze
        def rec(entry) = Rec.new(entry.state.topic, entry.topic_id, entry.state.partition, params(entry))
      end
    end
  end
end
