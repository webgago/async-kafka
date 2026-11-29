# frozen_string_literal: true

require_relative "errors"
require_relative "topic_partition"

module Async
  module Kafka
    # The one set of option checks. Option problems raise ConfigError (the exception is raised from a constructor,
    # see ConfigError); `topic!` is the exception to that rule because a topic name is a per-call argument and
    # raises ArgumentError. The message formats are part of the tests and of the documentation: keep them.
    module Validate
      module_function

      # A positive Numeric (or, with `allow_zero`, a non-negative one).
      def positive!(name, value, allow_zero: false)
        ok = value.is_a?(Numeric) && (allow_zero ? value >= 0 : value.positive?)
        raise ConfigError, "#{name} must be #{allow_zero ? "zero or " : ""}a positive number (got #{value.inspect})" unless ok
        value
      end

      def positive_integer!(name, value)
        raise ConfigError, "#{name} must be a positive Integer (got #{value.inspect})" unless value.is_a?(Integer) && value.positive?
        value
      end

      # Options that travel as an int32 in Fetch must be representable there; otherwise the first Fetch
      # would fail with an EncodeError and take the consumer down instead of failing fast here.
      def int32!(name, value, label = name)
        return value if value.is_a?(Integer) && value.between?(0, 0x7fff_ffff)
        raise ConfigError, "#{label} must be an Integer no larger than 2**31-1 (got #{value.inspect})"
      end

      def callable!(name, value)
        raise ConfigError, "#{name} must respond to #call (got #{value.inspect})" unless value.respond_to?(:call)
        value
      end

      def boolean!(name, value)
        raise ConfigError, "#{name} must be true or false (got #{value.inspect})" unless [true, false].include?(value)
        value
      end

      # One of `allowed` (Symbols); a String is accepted as its Symbol. Returns the Symbol.
      def one_of!(name, value, allowed, message = nil)
        value = value.to_sym if value.is_a?(String)
        return value if allowed.include?(value)
        raise ConfigError, message || "#{name} must be one of #{allowed.map(&:inspect).join(", ")} (got #{value.inspect})"
      end

      # A valid topic name: 1-249 characters of `a-z A-Z 0-9 . _ -`, not "." or "..". Raises ArgumentError (not
      # ConfigError: it is checked per call). Returns the topic. The producer, the consumer and TopicPartition
      # all use this one rule.
      def topic!(topic)
        TopicPartition.check_topic!(topic)
      end

      # Checks as callables for Options (`check:`): called with (name, value).
      POSITIVE = ->(name, value) {positive!(name, value)}
      NON_NEGATIVE = ->(name, value) {positive!(name, value, allow_zero: true)}
      POSITIVE_INTEGER = ->(name, value) {positive_integer!(name, value)}
      CALLABLE = ->(name, value) {callable!(name, value)}
      BOOLEAN = ->(name, value) {boolean!(name, value)}
    end
  end
end
