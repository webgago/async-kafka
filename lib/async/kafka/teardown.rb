# frozen_string_literal: true

require "async"

module Async
  module Kafka
    # Lets the clients shut down gracefully when a signal ends the process, with Ruby's default signal handling and
    # without a `trap` of ours (nothing here is process-wide; everything hangs off the one reactor the clients live in).
    #
    # Ruby raises SignalException in the main thread for SIGTERM, SIGHUP and the like (Interrupt for SIGINT). async
    # treats the two differently when that happens inside a reactor:
    #
    # * Interrupt: `Scheduler#run_loop` rescues it, calls `stop` (every non-transient task gets Async::Cancel, once),
    #   keeps running the loop until those tasks are finished, and re-raises the Interrupt. The clients' own fibers are
    #   transient, so they outlive the cancelled application task and its `ensure close` can still flush, commit and leave.
    # * any other SignalException: not rescued. It leaves the loop at once, `Sync`/`Async` reach `Fiber.set_scheduler(nil)`
    #   in an ensure, and the scheduler closes with `terminate`: Async::Cancel for EVERY task including the transient ones
    #   (the dispatcher, sender and reader fibers, the heartbeat), again and again on every pass of the loop. The
    #   application's `ensure close` runs while the fibers it waits for are being killed, so nothing is flushed,
    #   committed or left.
    #
    # `Teardown` makes the second case behave like the first, only for a reactor in which a client was created: the
    # scheduler gets a `scheduler_close` hook that, for a SignalException that is not an Interrupt, first does what
    # `run_loop` does for an Interrupt (stop, run until finished) and then lets async close the scheduler as before.
    # A second signal ends the graceful phase at once (it is raised out of the loop; async then terminates everything).
    #
    # A guard task also closes the clients that are still open when the stop comes from a signal (an application that
    # does not call `close`, or whose `close` was cut short): once the task that created a client has ended, the guard
    # calls its `close`, which flushes a producer, commits and leaves for a consumer. It does nothing for any other end of
    # a reactor (that is OwnerWatch's job, and it never flushes).
    module Teardown
      # Remembers the open clients of one scheduler and owns its guard task.
      class State
        def initialize(scheduler)
          @clients = ObjectSpace::WeakMap.new # client => the task that created it (weak: closed and dropped clients leave no trace)
          scheduler.extend(Hook)
          @guard = Async::Task.run(scheduler, transient: true, annotation: "kafka teardown guard") {guard}
        end

        def add(client, owner)
          @clients[client] = owner
        end

        private

        # Sleeps until the scheduler stops it. A Cancel whose cause is a signal is the start of the teardown, any other
        # cancel (the reactor simply ending) ends the guard quietly.
        def guard
          sleep
        rescue Async::Cancel => cancel
          close_clients if Teardown.signal?(cancel.cause)
        end

        def close_clients
          pending = @clients.keys.reject(&:closed?)
          return if pending.empty?
          guard = Async::Task.current
          pending.map do |client|
            owner = @clients[client]
            guard.async(annotation: "kafka teardown close") do
              wait_for(owner)
              client.close unless client.closed?
            rescue StandardError => e
              warn_failed(client, e)
            end
          end.each(&:wait)
        end

        # The application's own `ensure close` (and everything else it does while it unwinds) comes first.
        def wait_for(owner)
          return if owner.nil? || owner.finished? || owner.equal?(Async::Task.current)
          owner.wait
        rescue StandardError
          nil # the owner failed: its own error is nobody's business here
        rescue Exception => e # rubocop:disable Lint/RescueException
          raise if e.is_a?(Async::Cancel)
          nil
        end

        def warn_failed(client, error)
          logger = client.instance_variable_get(:@runtime)&.logger
          (logger || Runtime::LOGGER).warn(client, "closing the client after a signal failed", error)
        end
      end

      # Mixed into the scheduler of a reactor that holds a client (see the module comment).
      module Hook
        def scheduler_close(error = $!)
          begin
            Teardown.stop_gracefully(self, error) if Teardown.default_signal?(error)
          rescue SignalException
            Kernel.raise # a second signal: out of the graceful phase at once (async closes the scheduler below)
          rescue Exception => e # rubocop:disable Lint/RescueException
            Teardown.warn_failed_hook(e) # whatever happens, the scheduler must still close
          end
        ensure
          super()
        end

        # `Scheduler#cancel` walks the live list of the scheduler's children. An application task that ends at once
        # (it has no `ensure` that waits for anything) hands its transient children, the fibers of its clients, to the
        # scheduler while the walk is in progress, and the walk then cancels those as well: a client the application
        # never closed would be dead before anything could flush it. For a stop caused by a signal only the children
        # that exist when the signal arrives are cancelled; whatever joins them later is cancelled by the final stop
        # (every call of this method takes a new snapshot), after the guard task has closed the clients.
        def cancel(later = false, cause: $!)
          return super unless Teardown.signal?(cause)
          snapshot = []
          children&.each {|child| snapshot << child}
          snapshot.each {|child| child.cancel(later, cause: cause) unless child.finished?}
        end
      end

      # SIGTERM, SIGHUP, ...: a SignalException async does not handle. (Interrupt, SIGINT, is handled by async itself.)
      def self.default_signal?(error) = error.is_a?(SignalException) && !error.is_a?(Interrupt)

      def self.signal?(error) = error.is_a?(SignalException)

      # What `Scheduler#run_loop` does for an Interrupt: cancel the non-transient tasks once (without letting another
      # signal interrupt that, it is not safe to interrupt), then run the loop until they are finished.
      def self.stop_gracefully(scheduler, signal)
        return if scheduler.closed?
        Thread.handle_interrupt(::SignalException => :never) {scheduler.stop(cause: signal)}
        scheduler.run
      end

      @compatibility = {}
      @compatibility_lock = Mutex.new

      # nil when `scheduler_class` has the methods and parameter shapes the hook relies on (checked once per class and
      # remembered), else a String saying what is missing. The warning for an unsupported async is logged once.
      def self.incompatibility(scheduler_class = Async::Scheduler)
        @compatibility_lock.synchronize do
          return @compatibility[scheduler_class] if @compatibility.key?(scheduler_class)
          reason = check(scheduler_class)
          if reason
            version = defined?(Async::VERSION) ? Async::VERSION : "unknown"
            Runtime::LOGGER.warn(self, "graceful shutdown on SIGTERM disabled: unsupported async version #{version} (#{reason})")
          end
          @compatibility[scheduler_class] = reason
        end
      end

      def self.check(scheduler_class)
        return "Async::Cancel is missing" unless defined?(Async::Cancel)
        {scheduler_close: :optional_positional, cancel: :cause, stop: :cause}.each do |name, need|
          return "Scheduler##{name} is missing" unless scheduler_class.method_defined?(name)
          parameters = scheduler_class.instance_method(name).parameters
          ok = case need
          when :cause then parameters.any? {|type, key| (%i[key keyreq].include?(type) && key == :cause) || type == :keyrest}
          else parameters.empty? || parameters.any? {|type, _| %i[opt rest].include?(type)}
          end
          return "Scheduler##{name} has an unexpected signature #{parameters.inspect}" unless ok
        end
        %i[children run closed?].each do |name|
          return "Scheduler##{name} is missing" unless scheduler_class.method_defined?(name)
        end
        nil
      end

      def self.warn_failed_hook(error)
        Runtime::LOGGER.warn(self, "graceful shutdown after a signal failed", error)
      end

      # Called by the constructors of Producer, Consumer and Admin (inside their reactor) once they are complete.
      def self.watch(client, owner)
        scheduler = Fiber.scheduler
        return unless scheduler.is_a?(Async::Scheduler)
        return if incompatibility(scheduler.class)
        state = scheduler.instance_variable_get(:@async_kafka_teardown)
        state ||= scheduler.instance_variable_set(:@async_kafka_teardown, State.new(scheduler))
        state.add(client, owner)
      end
    end
  end
end
