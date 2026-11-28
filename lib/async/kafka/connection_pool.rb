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
        @closed = false
      end

      # A connected Connection for `key`, dialing (once, even for concurrent callers) if there is none usable.
      def checkout(key, host, port, node_id: nil)
        @locks[key].synchronize do
          raise ConnectionClosedError.new("connection pool is closed", host: host, port: port, request_sent: false) if @closed
          connection = @connections[key]
          return connection if connection&.connected?
          @connections.delete(key)
          connection = @factory.call(host, port, node_id)
          connection.connect # closes itself when it fails
          if @closed # the pool was closed while this connection was being dialed
            connection.close
            raise ConnectionClosedError.new("connection pool is closed", host: host, port: port, request_sent: false)
          end
          @connections[key] = connection
        end
      end

      # Closes and forgets every connection whose key matches the block.
      def close_where
        doomed = @connections.select {|key, _| yield key}
        doomed.each_key {|key| @connections.delete(key)}
        doomed.each_value(&:close)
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
    end
  end
end
