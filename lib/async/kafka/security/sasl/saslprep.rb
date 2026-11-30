# frozen_string_literal: true

require_relative "../../errors"
require_relative "saslprep/tables"

module Async
  module Kafka
    class Security
      module Sasl
        # SASLprep (RFC 4013), the stringprep (RFC 3454) profile SCRAM (RFC 5802) applies to user names and passwords,
        # in pure Ruby:
        #
        # 1. map: "commonly mapped to nothing" characters (B.1) vanish, non-ASCII space characters (C.1.2) become U+0020
        #    (U+200B is in both tables; B.1 wins, as in other SASLprep implementations)
        # 2. normalise: Unicode NFKC
        # 3. prohibit: ASCII and non-ASCII control characters (C.2.1, C.2.2), private use (C.3), non-characters (C.4),
        #    surrogates (C.5), inappropriate for plain text (C.6) or canonical representation (C.7), display-property
        #    and deprecated characters (C.8), tagging characters (C.9) and the non-ASCII spaces of C.1.2 (all gone after
        #    step 1)
        # 4. bidirectional rule (RFC 3454 section 6): a string with a right-to-left character (D.1) must not contain a
        #    left-to-right one (D.2) and must start and end with a right-to-left character
        #
        # Unassigned code points (A.1) are allowed: RFC 4013 section 2.5 prohibits them for "stored strings" only, and
        # a client that sends a password is in the "query" case, which is what most SCRAM clients do. A password the
        # server stored with a newer Unicode version than this Ruby's therefore still works.
        #
        # The tables of RFC 3454 are Unicode 3.2; B.1, C.* are copied from them, but D.1 and D.2 follow the current
        # Unicode Bidi_Class (R/AL and L) because Onigmo cannot query that property. The two agree on the characters that
        # existed in 3.2.
        #
        # NFKC is Ruby's (current Unicode), not pinned to Unicode 3.2 as RFC 4013 says: a few rare characters normalise
        # differently. Pinning would need a bundled Unicode 3.2 decomposition table; most SASLprep libraries do the same.
        #
        # Pure ASCII text without control characters comes back unchanged (the same bytes).
        module Saslprep
          T = Tables
          PROHIBITED = Regexp.union(T::C21, T::C22, T::C3, T::C4, T::C6, T::C7, T::C8, T::C9).freeze

          # Raised for text the profile prohibits; the message never contains the text.
          class Prohibited < ConfigError; end

          module_function

          # `text` is a UTF-8 String. Returns the prepared String; raises Prohibited.
          def call(text)
            return text if text.ascii_only? && !text.match?(T::C21)
            mapped = text.gsub(T::B1, "").gsub(T::C12, " ")
            result = mapped.unicode_normalize(:nfkc)
            raise Prohibited, "contains a prohibited character (RFC 4013)" if result.match?(PROHIBITED)
            check_bidi(result)
            result
          end

          def check_bidi(text)
            return unless text.match?(T::D1)
            raise Prohibited, "mixes right-to-left and left-to-right characters (RFC 3454 section 6)" if text.match?(T::D2)
            unless text[0].match?(T::D1) && text[-1].match?(T::D1)
              raise Prohibited, "starts or ends with a character that is not right-to-left (RFC 3454 section 6)"
            end
          end
          private_class_method :check_bidi
        end
      end
    end
  end
end
