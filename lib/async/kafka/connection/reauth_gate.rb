# frozen_string_literal: true

require "async/condition"

require_relative "../deadline"

module Async
  module Kafka
    class Connection
      # The admission control around a SASL re-authentication (KIP-368), kept apart from the request multiplexing
      # of Connection: requests count themselves in (`admit`); once a re-authentication starts (`begin_reauth`)
      # new requests park in arrival order instead, the gate waits until the admitted ones have been answered
      # (`drain`), and after the new SASL exchange the parked requests are released one at a time, each only after
      # its frame is on the wire (`replay`).
      #
      # It owns no socket and decides nothing about closing: `closed` says whether the connection is closed and
      # `raise_closed` raises the connection's "closed" error for a request that must give up.
      class ReauthGate
        # A request parked during re-authentication: `go` releases it (:go or :closed), `written` tells the replay
        # that its frame is on the wire (or that it gave up), which keeps the replay in arrival order.
        Ticket = Struct.new(:go, :written)

        def initialize(semaphore:, closed:, raise_closed:)
          @semaphore = semaphore
          @closed = closed
          @raise_closed = raise_closed
          @active = false
          @admitted = 0
          @parked = []
          @drained = Async::Condition.new
          @slot_freed = Async::Condition.new
        end

        def active? = @active

        # Idempotent: a request may have closed the gate already when the re-authentication timer gets to it.
        def begin_reauth = @active = true
        def end_reauth = @active = false

        # Counts the request as in flight for the drain before a re-authentication; while one is under way the
        # request waits in line first (ticket) and is released in arrival order. Yields the ticket (nil when the
        # request did not park). `exceeded` and `detail` build the timeout message lazily (see Deadline.within).
        def admit(limit, exceeded, detail)
          ticket = nil
          counted = false
          begin
            ticket = park(limit, exceeded, detail) if @active
            @admitted += 1
            counted = true
            yield ticket
          ensure
            ticket&.written&.push(true)
            if counted
              @admitted -= 1
              @slot_freed.signal
              @drained.signal if @admitted.zero?
            end
          end
        end

        # Waits until every admitted request has been answered. False when the connection closed meanwhile.
        def drain
          @drained.wait until @admitted.zero? || @closed.call
          !@closed.call
        end

        # Entries are released one at a time, each only after its frame is on the wire, so requests that arrive
        # during the replay queue up behind the ones still waiting. The block says whether the next
        # re-authentication is due: a long replay (a big backlog of slow requests) must not outlast the new session,
        # so once it is due the replay stops and returns false; the caller drains what was released, authenticates
        # again and continues with the rest. At least one entry is released per round, so the replay always makes
        # progress. An entry is only released when a request slot is free, so that it goes out at once and the
        # deadline is checked against the moment it is sent.
        def replay
          released = 0
          until @parked.empty?
            @slot_freed.wait while @semaphore.blocking? && !@closed.call
            return false if released.positive? && yield
            ticket = @parked.shift or break # (a parked caller may have given up while we waited for a slot)
            ticket.go << :go
            ticket.written.pop
            released += 1
          end
          true
        end

        # The connection closed: every parked request fails with its "closed" error.
        def release_all
          parked, @parked = @parked, []
          parked.each {|ticket| ticket.go << :closed}
        end

        private

        # Waits for the replay to release the request, at most until `limit`: a request that runs out of budget
        # parked leaves the line and fails with RequestTimeoutError (nothing was sent, the connection is left alone).
        def park(limit, exceeded, detail)
          ticket = Ticket.new(Thread::Queue.new, Thread::Queue.new)
          @parked << ticket
          begin
            verdict = Deadline.within(limit && limit - Deadline.now, exceeded, detail) {ticket.go.pop}
          rescue Exception # rubocop:disable Lint/RescueException
            # Cancelled (or out of budget) while parked: leave the line. When the replay already released this
            # ticket (it is no longer in the line) it is waiting for the frame to be written, so tell it nothing
            # will come.
            ticket.written << true unless @parked.delete(ticket)
            raise
          end
          if verdict == :closed || @closed.call
            ticket.written << true
            @raise_closed.call
          end
          ticket
        end
      end
    end
  end
end
