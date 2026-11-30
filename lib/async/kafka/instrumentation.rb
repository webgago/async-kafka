# frozen_string_literal: true

require_relative "errors"

module Async
  module Kafka
    # Client instrumentation: the `instrumentation:` option of Producer, Consumer, Processor, Admin and Cluster takes
    # an object that receives one call per event. Two shapes are accepted (checked when the client is created):
    #
    # * anything that responds to `call(event_name, payload)`: a lambda, a method, a {Metrics} object;
    # * anything that responds to `instrument(event_name, payload)` (and not to `call`): ActiveSupport::Notifications
    #   works as is, `instrumentation: ActiveSupport::Notifications`.
    #
    # `event_name` is a frozen String such as "request.async_kafka" (the constants of {Events}); `payload` is a new
    # Hash per event, owned by the receiver. The events and their payload keys are listed in docs/metrics.md.
    #
    # The receiver runs inline, in the fiber that produced the event, so it must be quick and must not block. An
    # exception it raises (StandardError) is logged as a warning and otherwise ignored: instrumentation never
    # breaks the client. Without the option (nil, the default) nothing is built or called: the call sites test one
    # reference and no payload Hash is allocated.
    module Instrumentation
      # The event names. Stable: renaming one is a breaking change.
      module Events
        SUFFIX = "async_kafka"

        REQUEST = "request.#{SUFFIX}"
        CONNECTION_CONNECT = "connection.connect.#{SUFFIX}"
        CONNECTION_AUTH = "connection.auth.#{SUFFIX}"
        CONNECTION_DISCONNECT = "connection.disconnect.#{SUFFIX}"
        PRODUCER_BATCH_SENT = "producer.batch_sent.#{SUFFIX}"
        PRODUCER_DELIVERY = "producer.delivery.#{SUFFIX}"
        PRODUCER_RETRY = "producer.retry.#{SUFFIX}"
        PRODUCER_BUFFER_WAIT = "producer.buffer_wait.#{SUFFIX}"
        CONSUMER_FETCH = "consumer.fetch.#{SUFFIX}"
        CONSUMER_POLL = "consumer.poll.#{SUFFIX}"
        CONSUMER_COMMIT = "consumer.commit.#{SUFFIX}"
        CONSUMER_REBALANCE = "consumer.rebalance.#{SUFFIX}"
        CONSUMER_LAG = "consumer.lag.#{SUFFIX}"
        PROCESSOR_HANDLER = "processor.handler.#{SUFFIX}"
        PROCESSOR_QUEUE = "processor.queue.#{SUFFIX}"

        ALL = constants.reject {|name| name == :SUFFIX || name == :ALL}.map {|name| const_get(name)}.freeze
      end

      # True for what `instrumentation:` accepts.
      def self.valid?(target) = target.respond_to?(:call) || target.respond_to?(:instrument)

      # The callable `(event, payload)` a Runtime keeps for `target` (nil for nil): it forwards to `call` or
      # `instrument` and turns a StandardError of the receiver into a warning on `logger`. Raises ConfigError for
      # anything else.
      def self.build(target, logger)
        return nil if target.nil?
        unless valid?(target)
          raise ConfigError, "instrumentation must respond to #call(event, payload) or #instrument(event, payload) " \
            "(got #{target.inspect})"
        end
        forward = target.respond_to?(:call) ? :call : :instrument
        lambda do |event, payload|
          target.public_send(forward, event, payload)
        rescue StandardError => e
          logger.warn(Instrumentation, "instrumentation raised on #{event}", e)
          nil
        end
      end

      # Option check for the option schemas (`check:`).
      CHECK = lambda do |name, value|
        unless valid?(value)
          raise ConfigError, "#{name} must respond to #call(event, payload) or #instrument(event, payload) (got #{value.inspect})"
        end
      end
    end
  end
end
