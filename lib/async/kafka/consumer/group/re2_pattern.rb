# frozen_string_literal: true

module Async
  module Kafka
    class Consumer
      module Group
        # Ruby Regexp -> the regex of ConsumerGroupHeartbeat v1 (`SubscribedTopicRegex`), which the broker compiles with
        # RE2/J and matches against the WHOLE topic name (like Java's `Pattern.matches`).
        #
        # A pattern is also sent only when it cannot match an internal topic (see internal_topic_risk).
        #
        # The translation is deliberately conservative: it accepts a small subset whose meaning is the same in Ruby
        # (Onigmo) and RE2, and gives a reason for anything else, so the member resolves such a pattern itself. Topic
        # names are ASCII letters, digits, `.`, `_` and `-` only, which is why differences about other characters (the
        # `\v` in `\s`, newlines and `.`, Unicode classes) do not matter for what is accepted.
        #
        # Accepted: literals, `.`, `^`, `$`, `|`, groups `( )` and `(?: )`, character classes (with ranges, negation, the
        # `\d \w \s` shorthands and the `[:alpha:]` kind of POSIX classes, no nesting, no `&&`), the greedy and lazy
        # quantifiers `* + ? {n} {n,} {n,m}`, escaped punctuation, `\d \D \w \W \s \S`, and the option `i` (as `(?i:...)`).
        # Not accepted: the options `m` and `x`, lookahead and lookbehind, atomic and named groups, inline flags (what
        # `/#{other_regexp}/` produces), backreferences, possessive quantifiers, other escapes (`\A \z \b \h \p{..}`), `{`
        # that is not a quantifier, non-ASCII characters, repeat counts above 1000 (the limit of RE2).
        module Re2Pattern
          POSIX_CLASS = /\A\[:\^?(?:alnum|alpha|blank|cntrl|digit|graph|lower|print|punct|space|upper|word|xdigit):\]/
          BRACES = /\A\{(\d+)(?:,(\d*))?\}/
          SHORTHANDS = "dDwWsS"
          MAX_REPEAT = 1000
          SUPPORTED_OPTIONS = Regexp::IGNORECASE

          # The one regex for all of `patterns` (a Regexp each, the application's own, not anchored), or the reason it
          # cannot be sent. Returns [regex, nil] or [nil, reason].
          def self.translate(patterns)
            parts = patterns.map do |pattern|
              part, reason = translate_one(pattern)
              return [nil, reason] unless part
              part
            end
            ["^(?:#{parts.map {|part| "(?:#{part})"}.join("|")})$", nil]
          end

          # [regex, nil] or [nil, reason] for one Regexp.
          def self.translate_one(pattern)
            extra = pattern.options & (Regexp::MULTILINE | Regexp::EXTENDED)
            unless extra.zero?
              flags = [(extra & Regexp::MULTILINE).zero? ? nil : "m", (extra & Regexp::EXTENDED).zero? ? nil : "x"].compact
              return [nil, "#{pattern.inspect} has the option #{flags.join("/")} (only i translates)"]
            end
            source = pattern.source
            return [nil, "#{pattern.inspect} has non-ASCII characters"] unless source.ascii_only?
            body, reason = scan(source)
            return [nil, "#{pattern.inspect} #{reason}"] unless body
            unsafe = internal_topic_risk(body)
            return [nil, "#{pattern.inspect} #{unsafe}"] if unsafe
            [(pattern.options & Regexp::IGNORECASE).zero? ? body : "(?i:#{body})", nil]
          end

          # The broker matches a regex against every topic, internal ones included (`__consumer_offsets`), while the member
          # never matches those. A pattern is sent only when it cannot match a name that starts with "_" unless the
          # pattern itself starts with "_": every top-level alternative must begin (after an optional `^`) with a literal
          # character other than "_" that is not optional, or with a literal "_". Returns nil when that holds, else the
          # reason.
          def self.internal_topic_risk(body)
            alternatives(body).each do |alt|
              text = alt.delete_prefix("^")
              first = text[0]
              literal = if first == "\\" then text[1]
              elsif first && !".[(*+?{|)^$".include?(first) then first
              end
              rest = text[(first == "\\" ? 2 : 1)..].to_s
              if literal.nil? || literal.match?(/[A-Za-z0-9]/) && first == "\\" || rest.start_with?("?", "*", "{0")
                return "does not start with a plain literal character, so the broker could match internal topics " \
                  "(names starting with _); begin the pattern with a literal such as orders or ^orders"
              end
            end
            nil
          end

          # The top-level `|` alternatives of `body`.
          def self.alternatives(body)
            parts = [+""]
            depth = 0
            in_class = false
            i = 0
            while i < body.length
              c = body[i]
              if c == "\\"
                parts.last << c << body[i + 1].to_s
                i += 2
                next
              end
              if in_class then in_class = false if c == "]"
              elsif c == "[" then in_class = true
              elsif c == "(" then depth += 1
              elsif c == ")" then depth -= 1
              elsif c == "|" && depth.zero?
                parts << +""
                i += 1
                next
              end
              parts.last << c
              i += 1
            end
            parts
          end

          # [translated source, nil] or [nil, reason].
          def self.scan(source)
            out = +""
            i = 0
            in_class = false
            while i < source.length
              c = source[i]
              if c == "\\"
                nxt = source[i + 1]
                return [nil, "ends with a backslash"] if nxt.nil?
                if nxt.match?(/[A-Za-z0-9]/) && !SHORTHANDS.include?(nxt)
                  return [nil, "uses \\#{nxt}, which differs between Ruby and RE2"]
                end
                out << c << nxt
                i += 2
              elsif in_class
                if c == "["
                  posix = POSIX_CLASS.match(source[i..])
                  return [nil, "has a nested character class"] unless posix
                  out << posix[0]
                  i += posix[0].length
                  next
                end
                return [nil, "has && in a character class"] if c == "&" && source[i + 1] == "&"
                in_class = false if c == "]"
                out << c
                i += 1
              else
                case c
                when "["
                  in_class = true
                  out << c
                  i += 1
                  if source[i] == "^"
                    out << "^"
                    i += 1
                  end
                  return [nil, "has a character class that starts with ]"] if source[i] == "]"
                when "("
                  if source[i + 1] == "?"
                    return [nil, "uses the group (?#{source[i + 2]}...), which RE2 does not know or reads differently"] unless source[i + 2] == ":"
                    out << "(?:"
                    i += 3
                  else
                    out << c
                    i += 1
                  end
                when "*", "+", "?"
                  out << c
                  i += 1
                  return [nil, "has a possessive quantifier"] if source[i] == "+"
                when "{"
                  match = BRACES.match(source[i..])
                  return [nil, "has a { that is not a quantifier"] unless match
                  counts = [match[1], match[2]].compact.reject(&:empty?).map(&:to_i)
                  return [nil, "repeats more than #{MAX_REPEAT} times"] if counts.any? {|n| n > MAX_REPEAT}
                  out << match[0]
                  i += match[0].length
                  return [nil, "has a quantifier {..} followed by ? or +"] if %w[? +].include?(source[i])
                else
                  out << c
                  i += 1
                end
              end
            end
            [out, nil]
          end
        end
      end
    end
  end
end
