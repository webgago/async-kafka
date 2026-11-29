# frozen_string_literal: true

# The optional async-runner integration: `require "async/kafka/runner"` in a runner script (or before the runner
# starts) adds `consume` and `kafka_defaults` to the script DSL. The core gem does not depend on async-runner.
begin
  require "async/runner/job"
rescue LoadError => e
  raise LoadError, "async/kafka/runner needs the async-runner gem (add `gem \"async-runner\"` to your Gemfile): #{e.message}"
end

require_relative "../kafka"

unless defined?(Async::Runner::Job)
  raise LoadError, "async/kafka/runner needs Async::Runner::Job from the async-runner gem"
end

module Async
  module Kafka
    # Runner script DSL for Kafka consumers:
    #
    #   #!/usr/bin/env -S bundle exec async-runner run -f
    #   require "async/kafka/runner"
    #
    #   kafka_defaults bootstrap_servers: "localhost:9092"
    #   rescue_from(Timeout::Error) {|error| logger.warn("giving up on a message: #{error.message}")}
    #
    #   run do
    #     consume "orders", group: "billing", commit: :batch, ordering: :partition do |message|
    #       process(message)
    #     end
    #   end
    #
    # (The `-S` is required on Linux, which passes the rest of a shebang line to env as one argument.)
    #
    # Each instance builds its own consumer inside `run` (never in `setup`, which runs before forking). `job_id`
    # makes the client id `"<group>-<job_id>"`, and with `static: true` the static group instance id, so a restarted
    # instance gets its partitions back (with `--hybrid` and `--restart` a restarted thread may take another
    # `job_id`; see async-runner). The job's `--jobs` limit bounds the concurrent handlers: the dispatcher blocks
    # while all slots are taken, exactly as `each_task` does.
    #
    # Handler exceptions go to the job's `rescue_from` handlers: when one matches, the message counts as handled and
    # its offset advances; when none matches the instance stops (running handlers finish, the offsets below the
    # failed message are committed), `consume` raises the error and the runner exits with 1; the message is
    # redelivered by the next run. SIGINT/SIGTERM stop the instance gracefully: the runner cancels the `run` block,
    # `consume` drains, commits and leaves the group in its `ensure`, and only then do the `rescue_from` handlers
    # see Interrupt/Terminate.
    module Runner
      ENV_COMMIT = "ASYNC_KAFKA_COMMIT"
      ENV_BOOTSTRAP = "KAFKA_BOOTSTRAP_SERVERS"

      module JobExtension
        # Defaults for every `consume` of the script: bootstrap_servers:, commit:, ordering:, and any other option
        # of `consume`. Call it at the top of the script or in `setup`.
        def kafka_defaults(**options)
          @kafka_defaults = (@kafka_defaults || {}).merge(options)
        end

        # The processor of the running `consume` of this instance (for `kafka_processor.stop`, stats), nil outside it.
        attr_reader :kafka_processor

        # Subscribes to `topics` (a name or an Array) in consumer group `group:` and runs the block for every message.
        # Returns when stopped; see Processor for all options (`commit:`, `ordering:`, `commit_interval:`, ...).
        #
        # group::             required
        # static::            use "<group>-<job_id>" as the static group instance id (else kafka_defaults, else false)
        # bootstrap_servers:: else kafka_defaults, else ENV["KAFKA_BOOTSTRAP_SERVERS"]
        # commit::            :batch or :message; else ENV["ASYNC_KAFKA_COMMIT"] ("batch"/"message"), else
        #                     kafka_defaults, else :batch
        # on_error::          else kafka_defaults, else the job's rescue_from handlers
        def consume(topics, group:, static: nil, bootstrap_servers: nil, commit: nil, ordering: nil, on_error: nil,
          **options, &handler)
          raise ArgumentError, "consume needs a block taking the message" unless handler
          defaults = @kafka_defaults || {}
          bootstrap_servers ||= defaults[:bootstrap_servers] || ENV[ENV_BOOTSTRAP]
          if bootstrap_servers.nil? || bootstrap_servers.to_s.empty?
            raise ConfigError, "consume needs bootstrap_servers: (an option, kafka_defaults or ENV[#{ENV_BOOTSTRAP.inspect}])"
          end
          commit ||= commit_from_env || defaults[:commit] || :batch
          ordering ||= defaults[:ordering] || :partition
          static = defaults.fetch(:static, false) if static.nil? # a per-call false overrides a default true
          id = "#{group}-#{job_id}"
          on_error ||= defaults[:on_error] || ->(error, _message) {handle_exception(error)}
          merged = defaults.except(:bootstrap_servers, :commit, :ordering, :on_error, :static).merge(options)
          merged[:client_id] ||= id
          merged[:group_instance_id] ||= id if static
          merged[:concurrency] ||= self.options[:jobs]
          spawner = method(:async)
          @kafka_processor = Processor.new(topics, bootstrap_servers: bootstrap_servers, group_id: group, commit: commit,
            ordering: ordering, spawn: ->(&block) {spawner.call(&block)}, logger: logger,
            on_error: on_error, **merged)
          @kafka_processor.run(&handler)
        ensure
          @kafka_processor = nil
        end

        private

        def commit_from_env
          value = ENV[ENV_COMMIT]
          return nil if value.nil? || value.empty?
          unless %w[batch message].include?(value.downcase)
            raise ConfigError, "#{ENV_COMMIT} must be batch or message (got #{value.inspect})"
          end
          value.downcase.to_sym
        end
      end
    end
  end
end

Async::Runner::Job.include(Async::Kafka::Runner::JobExtension)
