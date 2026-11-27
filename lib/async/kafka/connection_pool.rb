# frozen_string_literal: true

require_relative "connection"

module Async
  module Kafka
    # Connections keyed by [host, port, purpose]. Separate purposes get separate TCP connections so a long
    # poll (:fetch) or a group join (:group) never queues behind ordinary traffic. Keyed by address rather
    # than node id so a bootstrap address and the same broker discovered via metadata share one connection.
    class ConnectionPool
      PURPOSES = %i[normal fetch produce group].freeze

      # The block builds an unconnected Connection: factory.call(host, port, node_id).
      def initialize(&factory)
        @factory = factory
        @connections = {}
        @locks = Hash.new {|hash, key| hash[key] = Mutex.new}
        @closed = false
      end

      # A connected Connection, dialing (once, even for concurrent callers) if there is none usable.
      def checkout(host, port, purpose: :normal, node_id: nil)
        raise ArgumentError, "unknown purpose #{purpose.inspect}" unless PURPOSES.include?(purpose)
        key = [host, port, purpose]
        @locks[key].synchronize do
          raise ConnectionClosedError.new("connection pool is closed", host: host, port: port, request_sent: false) if @closed
          connection = @connections[key]
          return connection if connection&.connected?
          @connections.delete(key)
          connection = @factory.call(host, port, node_id)
          connection.connect
          @connections[key] = connection
        end
      end

      # Connections currently open, optionally for one purpose.
      def open_connections(purpose: nil)
        @connections.select {|(_, _, p), c| (purpose.nil? || p == purpose) && c.connected?}.values
      end

      def size = @connections.size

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
