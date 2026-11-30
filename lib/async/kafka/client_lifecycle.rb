# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "errors"
require_relative "options"
require_relative "owner_watch"
require_relative "cluster"
require_relative "teardown"

module Async
  module Kafka
    # What Producer and Consumer do the same way: check the reactor, take or build the Cluster, watch their owner
    # task, and close exactly once.
    #
    # An includer calls `setup_cluster!` first in its constructor, then `start_owner_watch`, and wraps its close in
    # `close_once`. It gets `@parent` (the task that created it), `@cluster` and `@owns_cluster`.
    module ClientLifecycle
      # Where Producer and Consumer look for the bootstrap servers when neither `bootstrap_servers:` nor `cluster:`
      # is given (an empty value counts as unset).
      ENV_BOOTSTRAP_SERVERS = "KAFKA_BOOTSTRAP_SERVERS"

      def self.included(client)
        client.extend(ClassMethods)
      end

      module ClassMethods
        # Creates the client, yields it and closes it afterwards: `Producer.open(bootstrap_servers: ...) {|producer| ...}`.
        def open(**options)
          client = new(**options)
          begin
            yield client
          ensure
            client.close
          end
        end
      end

      # The state of one close: not started, running, done. Whoever starts it (`begin!` returns true once)
      # must `finish!` it; everybody else `wait`s. Producer::Lifecycle keeps one of these, so that a producer's
      # `done!` is this latch finishing.
      class CloseLatch
        def initialize
          @started = false
          @done = false
          @signal = Async::Condition.new
        end

        def started? = @started
        def done? = @done

        # True for the first caller only.
        def begin!
          return false if @started
          @started = true
        end

        # Ends the close (also marks it started, for a client that was stopped from outside without a close).
        def finish!
          @started = true
          @done = true
          @signal.signal
        end

        def wait
          @signal.wait until @done
        end
      end

      private

      # Checks the reactor and the `bootstrap_servers:` / `cluster:` exclusivity (with neither given,
      # ENV["KAFKA_BOOTSTRAP_SERVERS"] supplies the servers), splits `options` into the
      # client's own (declared in `schema`) and the Cluster's, validates the own ones, and takes the given cluster
      # or builds one the client then owns (Cluster options given together with `cluster:` are ignored, with one
      # warning naming them, see warn_ignored_cluster_options). `forward` names the own options that the new Cluster gets as well
      # (client_id: ...); `unchecked` names own options that are filled in but not validated. Returns the resolved own options (every name of `schema`, defaults filled in).
      # Raises ReactorRequiredError and ConfigError (conflicting arguments, unknown or invalid options, with a
      # "did you mean" hint for a misspelling).
      def setup_cluster!(name, schema, bootstrap_servers:, cluster:, options:, forward: %i[client_id], unchecked: [])
        raise ReactorRequiredError, "Async::Kafka::#{name} must be created inside an Async reactor (Sync { ... })" unless
          Async::Task.current?
        if bootstrap_servers.nil? && cluster.nil?
          from_env = ENV[ENV_BOOTSTRAP_SERVERS]
          bootstrap_servers = from_env unless from_env.nil? || from_env.empty?
        end
        if bootstrap_servers.nil? && cluster.nil?
          raise ConfigError, "pass bootstrap_servers: or cluster:, or set ENV[#{ENV_BOOTSTRAP_SERVERS.inspect}]"
        end
        raise ConfigError, "pass either bootstrap_servers: or cluster:, not both" if bootstrap_servers && cluster
        own, cluster_options = Options.partition(options, own: schema, rest: Cluster::OPTIONS)
        resolved = schema.resolve(own, unchecked: unchecked)
        @parent = Async::Task.current
        @owns_cluster = cluster.nil?
        warn_ignored_cluster_options(name, cluster_options, resolved[:logger]) if cluster && !cluster_options.empty?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, **resolved.slice(*forward), **cluster_options)
        resolved
      end

      # One warning per client construction: the Cluster options passed together with `cluster:` have no effect, the
      # shared cluster keeps the settings it was created with. Goes to the client's `logger:` (Console by default).
      def warn_ignored_cluster_options(name, ignored, logger)
        names = ignored.keys.map {|option| "#{option}:"}.join(", ")
        (logger || Runtime::LOGGER).warn(self, "Async::Kafka::#{name}: ignoring #{names} because cluster: was given " \
          "(the shared cluster keeps its own settings; pass these options to Cluster.new instead)")
      end

      # One transient fiber that calls the block once when the task that created the client is gone (see OwnerWatch).
      def start_owner_watch(interval, annotation, &on_orphan)
        @watch = OwnerWatch.start(@parent, interval: interval, annotation: annotation, &on_orphan)
      end

      def close_latch = (@close_latch ||= CloseLatch.new)

      # Runs the block once, for the first caller; returns true for that caller. Every later caller waits until the
      # first one has finished (also when it failed or was cancelled) and gets false, so after any `close` returned,
      # the client is closed whoever closed it. `reentrant:` is a callable that is true for a caller that is
      # running inside the close itself (a callback the close is waiting for): waiting there would deadlock, so
      # that caller returns at once.
      def close_once(reentrant: nil)
        latch = close_latch
        unless latch.begin!
          latch.wait unless reentrant&.call
          return false
        end
        begin
          yield
        ensure
          latch.finish!
        end
        true
      end

      # Whether a close (or abandon) already started: the guard of `abandon`, which must never wait for one.
      def close_started? = close_latch.started?

      # The cluster side of a close: connections the client owns, and the cluster itself when the client built it.
      # Never takes down another client's connections on a shared cluster.
      def release_cluster!
        @cluster.close_owner_connections(self)
        @cluster.close if @owns_cluster
      end
    end
  end
end
