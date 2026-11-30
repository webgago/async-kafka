# frozen_string_literal: true

require "openssl"
require "securerandom"

module Async
  module Kafka
    class Security
      module Sasl
        # SCRAM (RFC 5802, RFC 7677) without channel binding. The client side of the three-message exchange:
        #
        #   initial_response            -> client-first  "n,,n=<user>,r=<nonce>"
        #   receive(server_first)       -> client-final  "c=biws,r=<nonce+server>,p=<proof>"
        #   receive(server_final)       -> nil (the server signature was verified)
        #
        # With `tokenauth: true` (a delegation token, KIP-48) the client-first message ends with `,tokenauth=true`.
        # User names and passwords are used as raw UTF-8 bytes, as Kafka's Java client does, unless the configuration
        # says `saslprep: true` (RFC 4013, see Saslprep), in which case it has already prepared them.
        class Scram
          DIGESTS = {scram_sha_256: "SHA256", scram_sha_512: "SHA512", sha1: "SHA1"}.freeze

          class Failure < StandardError; end

          # `digest` is a key of DIGESTS (SHA-1 only exists for the RFC 5802 test vector); `nonce` is a callable
          # returning the client nonce (tests pin it).
          def initialize(config, digest: config.mechanism, min_iterations: config.scram_min_iterations,
            max_iterations: config.scram_max_iterations, nonce: -> {SecureRandom.base64(24)})
            @config = config
            @digest_name = DIGESTS.fetch(digest)
            @min_iterations = min_iterations
            @max_iterations = max_iterations
            @client_nonce = nonce.call
            @state = :start
          end

          # The server signature of the last exchange, for tests.
          attr_reader :server_signature

          def initial_response
            @state = :sent_first
            @username = escape(@config.username)
            authzid = @config.authzid
            @gs2_header = authzid && !authzid.empty? ? "n,a=#{escape(authzid)}," : "n,,"
            @password = @config.password.b
            # the extensions follow the nonce inside the bare message (RFC 5802 `[reserved-mext ","] / extensions`),
            # so the client proof covers them; Kafka's delegation token authentication sets tokenauth=true
            extensions = @config.tokenauth ? ",tokenauth=true" : ""
            @client_first_bare = "n=#{@username},r=#{@client_nonce}#{extensions}"
            "#{@gs2_header}#{@client_first_bare}".b
          end

          def receive(message)
            message = message.to_s.dup.force_encoding(Encoding::UTF_8)
            case @state
            when :sent_first then client_final(message)
            when :sent_final then verify_server_final(message)
            else raise Failure, "unexpected SCRAM message from the server"
            end
          end

          private

          def client_final(server_first)
            fields = parse(server_first)
            fail_with_server_error(fields)
            nonce = fields["r"] or raise Failure, "the SCRAM server-first message has no nonce (r=)"
            salt_b64 = fields["s"] or raise Failure, "the SCRAM server-first message has no salt (s=)"
            iterations_text = fields["i"] or raise Failure, "the SCRAM server-first message has no iteration count (i=)"
            raise Failure, "the SCRAM server requires an unsupported extension (m=)" if fields.key?("m")
            unless nonce.start_with?(@client_nonce) && nonce.bytesize > @client_nonce.bytesize
              raise Failure, "the SCRAM server nonce does not extend the client nonce"
            end
            unless iterations_text.match?(/\A[1-9]\d{0,9}\z/)
              raise Failure, "the SCRAM server-first message has an invalid iteration count"
            end
            iterations = iterations_text.to_i
            if iterations < @min_iterations
              raise Failure, "the SCRAM server asked for #{iterations} PBKDF2 iterations, below the minimum of " \
                "#{@min_iterations} (sasl: scram_min_iterations)"
            end
            if iterations > @max_iterations
              # PBKDF2 runs synchronously and holds the interpreter lock for the whole derivation (RFC 5802 section 9)
              raise Failure, "the SCRAM server asked for #{iterations} PBKDF2 iterations, above the maximum of " \
                "#{@max_iterations} (sasl: scram_max_iterations)"
            end
            salt = salt_b64.unpack1("m0")
            without_proof = "c=#{[@gs2_header].pack("m0")},r=#{nonce}"
            auth_message = "#{@client_first_bare},#{server_first},#{without_proof}"

            salted = OpenSSL::PKCS5.pbkdf2_hmac(@password, salt, iterations, digest_length, @digest_name)
            client_key = hmac(salted, "Client Key")
            stored_key = OpenSSL::Digest.digest(@digest_name, client_key)
            signature = hmac(stored_key, auth_message)
            proof = client_key.bytes.zip(signature.bytes).map {|a, b| a ^ b}.pack("C*")
            @server_signature = hmac(hmac(salted, "Server Key"), auth_message)
            @state = :sent_final
            "#{without_proof},p=#{[proof].pack("m0")}".b
          rescue ArgumentError => e
            raise Failure, "the SCRAM server-first message is malformed (#{e.message})"
          end

          def verify_server_final(server_final)
            fields = parse(server_final)
            fail_with_server_error(fields)
            verifier = fields["v"] or raise Failure, "the SCRAM server-final message has no signature (v=)"
            received = verifier.unpack1("m0")
            unless received.bytesize == @server_signature.bytesize &&
                OpenSSL.fixed_length_secure_compare(received, @server_signature)
              raise Failure, "the SCRAM server signature does not match: the server does not know the password"
            end
            @state = :done
            nil
          rescue ArgumentError => e
            raise Failure, "the SCRAM server-final message is malformed (#{e.message})"
          end

          def parse(message)
            message.split(",").to_h do |part|
              key, value = part.split("=", 2)
              raise Failure, "malformed SCRAM message from the server" if key.nil? || key.empty? || value.nil?
              [key, value]
            end
          end

          def fail_with_server_error(fields)
            raise Failure, "the SCRAM server reported an error: #{fields["e"]}" if fields.key?("e")
          end

          def hmac(key, data) = OpenSSL::HMAC.digest(@digest_name, key, data)
          def digest_length = OpenSSL::Digest.new(@digest_name).digest_length

          # RFC 5802 saslname: "=" -> "=3D", "," -> "=2C".
          def escape(name) = name.gsub("=", "=3D").gsub(",", "=2C")
        end
      end
    end
  end
end
