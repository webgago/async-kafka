# frozen_string_literal: true

module Async
  module Kafka
    # Root of every error this client raises itself, the protocol codec's (Protocol::Error) included.
    class Error < StandardError
      # Whether repeating the same operation, unchanged, may succeed (and is safe to repeat: see
      # ConnectionError#safe_to_resend?).
      def retriable? = false

      # Whether the failure is temporary: waiting and trying again (possibly elsewhere) may get past it.
      # This is the question callers usually ask; it defaults to `retriable?`.
      def transient? = retriable?
    end
  end
end
