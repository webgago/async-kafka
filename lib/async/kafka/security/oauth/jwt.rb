# frozen_string_literal: true

require "json"

module Async
  module Kafka
    class Security
      module OAuth
        # Reads the claims of a JWT. This is NOT validation: the signature is not checked (the client has no business
        # trusting or distrusting a token it only forwards; the broker validates it). It exists to learn the `exp`
        # (when to refresh a token whose endpoint did not say) and the `sub` (the principal, for logs and authzid).
        module Jwt
          # The payload as a Hash, or nil when the value is not a JWT (an opaque token) or its payload is not JSON.
          def self.claims(token)
            parts = token.to_s.split(".", -1)
            return nil unless parts.size == 3 && !parts[1].empty?
            claims = JSON.parse(parts[1].tr("-_", "+/").unpack1("m"))
            claims.is_a?(Hash) ? claims : nil
          rescue ArgumentError, JSON::ParserError
            nil
          end

          # `exp` as a Time, or nil.
          def self.expires_at(token)
            exp = claims(token)&.fetch("exp", nil)
            exp.is_a?(Numeric) && exp.finite? ? Time.at(exp) : nil
          end

          # `sub` as a String, or nil.
          def self.subject(token)
            sub = claims(token)&.fetch("sub", nil)
            sub.is_a?(String) && !sub.empty? ? sub : nil
          end
        end
      end
    end
  end
end
