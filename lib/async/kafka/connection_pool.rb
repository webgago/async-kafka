# frozen_string_literal: true

require_relative "connection"

module Async
  module Kafka
    # Connections under caller-chosen keys. The cluster uses [node_id, purpose] for brokers found via
    # metadata (separate purposes get separate TCP connections so a long poll never queues behind ordinary
    # traffic) and [:bootstrap, host, port] for bootstrap addresses, which are never shared with node ids.
    class ConnectionPool
      PURPOSES = %i[normal fetch produce group].freeze

      # The block builds an unconnected Connection: factory.call(host, port, node_id).
      def initialize(&factory)
        @factory = factory
        @connections = {}
        @locks = Hash.new {|hash, key| hash[key] = Mutex.new}
        @dialing = {}
        @waiting = Hash.new(0) # callers inside #checkout per key (queued on the lock, or holding it)
        @generations = Hash.new(0) # bumped by close_where so a dial that overlapped it is discarded
        @closed = false
      end

      # A connected Connection for `key`, dialing (once, even for concurrent callers) if there is none usable.
      def checkout(key, host, port, node_id: nil)
        # Read before queueing on the key lock: if close_where invalidates the key while this caller waits
        # behind another dial, the address it resolved is obsolete and it must not dial or cache it.
        generation = @generations[key]
        @waiting[key] += 1
        begin
          @locks[key].synchronize do
            raise ConnectionClosedError.new("connection pool is closed", host: host, port: port, request_sent: false) if @closed
            if @generations[key] != generation
              raise ConnectionClosedError.new("connection to #{host}:#{port} was discarded while it was queued", host: host, port: port,
                request_sent: false)
            end
            connection = @connections[key]
            return connection if connection&.connected? && connection.host == host && connection.port == port
            @connections.delete(key)
            connection&.close # unusable, or dialed for an address the caller no longer wants
            dial(key, host, port, node_id, generation)
          end
        ensure
          release_waiting(key, generation)
        end
      end

      # Closes and forgets every connection whose key matches the block, and makes a dial in progress for a
      # matching key fail instead of being cached. Keys nobody is using (or dialing) any more lose their lock and
      # generation entries too, so closed owners do not leave bookkeeping behind.
      def close_where
        @waiting.each_key {|key| @generations[key] += 1 if yield(key)}
        doomed = @connections.select {|key, _| yield key}
        doomed.each_key {|key| @connections.delete(key)}
        doomed.each_value(&:close)
        forget_idle {|key| yield key}
      end

      def size = @connections.size

      # The connections currently held (for diagnostics and tests).
      def connections = @connections.values

      def close
        @closed = true
        connections = @connections.values
        @connections.clear
        connections.each(&:close)
      end

      def closed? = @closed

      private

      # The last caller out of a key that close_where invalidated while it was inside (a dial that was interrupted, a
      # queue it was waiting in) removes the lock and generation: nobody is left that needs them, and an owner that
      # is gone would otherwise leave them behind for good.
      def release_waiting(key, generation)
        @waiting.delete(key) if (@waiting[key] -= 1) <= 0
        return unless @waiting[key].zero? && @generations[key] != generation && !@connections.key?(key)
        @locks.delete(key)
        @generations.delete(key)
      end

      # Drops the lock and generation of matching keys that nobody is inside #checkout for (so nobody waits for them).
      def forget_idle
        @locks.delete_if do |key, lock|
          next false unless yield(key) && !lock.locked? && !@waiting.key?(key)
          @generations.delete(key)
          true
        end
      end

      # Called with the key's lock held.
      def dial(key, host, port, node_id, generation)
        @dialing[key] = true
        begin
          connection = @factory.call(host, port, node_id)
          connection.connect # closes itself when it fails
        ensure
          @dialing.delete(key)
        end
        # The pool was closed, or close_where hit this key (e.g. the node moved), while the dial was suspended.
        if @closed || @generations[key] != generation
          connection.close
          reason = @closed ? "connection pool is closed" : "connection to #{host}:#{port} was discarded while it was being dialed"
          raise ConnectionClosedError.new(reason, host: host, port: port, request_sent: false)
        end
        @connections[key] = connection
      end
    end
  end
end
