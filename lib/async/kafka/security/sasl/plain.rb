# frozen_string_literal: true

module Async
  module Kafka
    class Security
      module Sasl
        # RFC 4616: one client message, `authzid NUL username NUL password`, UTF-8, no server challenge.
        class Plain
          def initialize(config)
            @config = config
          end

          def initial_response
            [@config.authzid.to_s, @config.username, @config.password].join("\0").b
          end

          # The server's answer to the single message; nothing more to send.
          def receive(_challenge) = nil
        end
      end
    end
  end
end
