# frozen_string_literal: true

require "openssl"
require "ipaddr"
require "socket"

require_relative "../errors"
require_relative "secret"
require_relative "../runtime"

module Async
  module Kafka
    class Security
      # TLS for broker connections: the SSLContext built from the `ssl:` options and the socket factory that
      # dials, wraps the socket in an SSLSocket (SNI, certificate and host name verification) and handshakes
      # under the fiber scheduler. The resulting SSLSocket plugs into Connection like a plain socket.
      module Tls
        MIN_VERSIONS = {
          TLS1_2: OpenSSL::SSL::TLS1_2_VERSION, TLS1_3: OpenSSL::SSL::TLS1_3_VERSION
        }.freeze
        KEYS = %i[ca_file ca_path cert_file key_file key_password verify hostname_verification min_version ciphers
          ssl_context reload_interval].freeze
        DEFAULT_RELOAD_INTERVAL = 10
        PEM_CERTIFICATE = /-----BEGIN CERTIFICATE-----.+?-----END CERTIFICATE-----/m

        # What a handshake that ends in EOF or one of these OpenSSL messages means: the peer does not speak TLS.
        NOT_TLS = /wrong version number|packet length too long|http request|unknown protocol|record layer failure|
          first record does not look like a TLS|bad record mac/xi

        # ca_file / ca_path::      trust anchors (PEM file / hashed directory); the system trust store when neither is set
        # cert_file / key_file::   client certificate (a chain file is fine) and key for mutual TLS; both or neither
        # key_password::           String or a callable returning it (called once, when the config is built)
        # verify::                 verify the broker certificate (default true); must be true or false, anything else
        #                          (nil included) is a ConfigError; false logs a warning once
        # hostname_verification::  check the certificate against the host name used to connect (default true)
        # min_version::            :TLS1_2 (default) or :TLS1_3
        # ciphers::                OpenSSL cipher list (TLS 1.2 and below), nil = OpenSSL defaults
        # reload_interval::        seconds (default 10): how often the files named by ca_file, ca_path, cert_file and
        #                          key_file are checked for a change (a cheap stat; the files' modification time, size
        #                          and inode), or how often a callable `ssl_context:` is called. When one changed the
        #                          context is built again and the NEXT connection uses it; open connections keep their
        #                          session (and re-authenticate over it as before). A rebuild that fails (a certificate
        #                          replaced before its key, an unreadable file) logs a warning and keeps the previous
        #                          context; it is tried again when a file changes again. 0 checks on every new connection; nil or false turns reloading off.
        #                          Applies only when files are given (or `ssl_context:` is a callable).
        # ssl_context::            a ready OpenSSL::SSL::SSLContext, or a callable returning one (called when the
        #                          config is built, and again at most every reload_interval seconds when a new
        #                          connection is opened: cache inside it if building is expensive; an error it raises
        #                          keeps the previous context). It replaces every option above except
        #                          hostname_verification (its own verify_mode decides whether the peer is verified;
        #                          hostname_verification: false also applies when it has verify_hostname set: the
        #                          handshake then skips OpenSSL's own host name check; the context is never changed).
        #                          The context stays yours: it is used as given (not copied or frozen), `verify?`
        #                          reads its live mode, and changing it after the connections were opened is up to you
        class Config
          attr_reader :hostname_verification

          def initialize(logger: nil, clock: nil, **options)
            unknown = options.keys - KEYS
            raise ConfigError, "unknown ssl: option(s) #{unknown.map(&:inspect).join(", ")}" unless unknown.empty?
            @hostname_verification = options.fetch(:hostname_verification, true)
            unless [true, false].include?(@hostname_verification)
              raise ConfigError, "ssl: hostname_verification must be true or false"
            end
            @verify = options.fetch(:verify, true)
            unless [true, false].include?(@verify)
              raise ConfigError, "ssl: verify must be true or false (got #{@verify.inspect}); only an explicit false " \
                "turns certificate verification off"
            end
            logger ||= Runtime::LOGGER
            @reloader = build_reloader(options, logger, clock)
            @summary = summarize(options)
            warn_insecure(logger)
            freeze
          end

          # The context in use now (the one the last new connection got). Does not check for a reload.
          def context = @reloader.current

          # The context for a NEW connection: checks the files (or calls the `ssl_context:` callable) when
          # `reload_interval` seconds have passed since the last check, and rebuilds the context if they changed.
          def connection_context = @reloader.fetch

          # Whether the broker certificate is verified: read from the context in use, so a supplied `ssl_context:`
          # (which stays the caller's object, never frozen or copied here) that is switched later is not misreported.
          def verify? = context.verify_mode != OpenSSL::SSL::VERIFY_NONE

          def socket_factory
            config = self
            lambda do |host, port, connect_timeout:|
              Tls.connect(config, host, port, connect_timeout: connect_timeout)
            end
          end

          def to_s = inspect
          def inspect = "#<#{self.class.name} #{@summary} verify=#{verify?} hostname_verification=#{@hostname_verification}>"

          private

          def build_reloader(options, logger, clock)
            source = options[:ssl_context]
            dynamic = source.respond_to?(:call)
            files = source ? [] : watched_files(options)
            interval = options.fetch(:reload_interval, DEFAULT_RELOAD_INTERVAL)
            reloadable = dynamic || !files.empty?
            unless interval.nil? || interval == false || (interval.is_a?(Numeric) && interval >= 0)
              raise ConfigError, "ssl: reload_interval must be a number of seconds >= 0, or nil/false (got #{interval.inspect})"
            end
            if options.key?(:reload_interval) && !reloadable
              raise ConfigError, "ssl: reload_interval needs ca_file/cert_file/key_file/ca_path or a callable ssl_context"
            end
            interval = nil unless reloadable
            builder = if dynamic
              # an error of the provider is reported by class only: its message might hold what it was fetching
              -> {checked_context(call_provider(source))}
            elsif source
              -> {checked_context(source)}
            else
              -> {build_context(options)}
            end
            initial = builder.call
            Reloader.new(initial: initial, builder: builder, files: files, interval: interval || nil, logger: logger,
              clock: clock || Runtime::CLOCK)
          end

          def call_provider(source)
            source.call
          rescue StandardError => e
            raise ConfigError.new("ssl: the ssl_context callable failed (#{e.class})"), cause: nil
          end

          def watched_files(options)
            %i[ca_file ca_path cert_file key_file].filter_map {|key| options[key]}
          end

          def checked_context(context)
            return context if context.is_a?(OpenSSL::SSL::SSLContext)
            raise ConfigError, "ssl: ssl_context must be (or return) an OpenSSL::SSL::SSLContext, got #{context.class}"
          end

          def build_context(options)
            context = OpenSSL::SSL::SSLContext.new
            context.min_version = min_version(options.fetch(:min_version, :TLS1_2))
            context.verify_mode = @verify ? OpenSSL::SSL::VERIFY_PEER : OpenSSL::SSL::VERIFY_NONE
            # Host name verification is done explicitly after the handshake (it also covers IP addresses and
            # does not depend on SNI being set).
            context.verify_hostname = false
            trust(context, options)
            client_certificate(context, options)
            context.ciphers = options[:ciphers] if options[:ciphers]
            context.options |= OpenSSL::SSL::OP_IGNORE_UNEXPECTED_EOF if defined?(OpenSSL::SSL::OP_IGNORE_UNEXPECTED_EOF)
            context.freeze
            context
          rescue OpenSSL::OpenSSLError, SystemCallError => e
            raise ConfigError, "invalid ssl: options: #{e.class}: #{e.message}"
          end

          def min_version(value)
            MIN_VERSIONS.fetch(value.to_s.upcase.to_sym) do
              raise ConfigError, "ssl: min_version must be :TLS1_2 or :TLS1_3 (got #{value.inspect})"
            end
          end

          def trust(context, options)
            ca_file = options[:ca_file]
            ca_path = options[:ca_path]
            if ca_file || ca_path
              readable!(ca_file, "ca_file") if ca_file
              raise ConfigError, "ssl: ca_path #{ca_path.inspect} is not a directory" if ca_path && !File.directory?(ca_path)
              context.ca_file = ca_file if ca_file
              context.ca_path = ca_path if ca_path
            else
              store = OpenSSL::X509::Store.new
              store.set_default_paths
              context.cert_store = store
            end
          end

          def client_certificate(context, options)
            cert_file = options[:cert_file]
            key_file = options[:key_file]
            return if cert_file.nil? && key_file.nil?
            raise ConfigError, "ssl: cert_file and key_file must be given together" unless cert_file && key_file
            readable!(cert_file, "cert_file")
            readable!(key_file, "key_file")
            certificates = File.read(cert_file).scan(PEM_CERTIFICATE).map {|pem| OpenSSL::X509::Certificate.new(pem)}
            raise ConfigError, "ssl: cert_file #{cert_file.inspect} holds no PEM certificate" if certificates.empty?
            password = key_password(options[:key_password])
            context.cert = certificates.first
            context.extra_chain_cert = certificates.drop(1) unless certificates.one?
            context.key = OpenSSL::PKey.read(File.read(key_file), password)
          end

          # The key password (a String or a callable). A callable that fails is reported by class only and without a
          # `cause`, like the SASL credential callables: its message might hold the password.
          def key_password(value)
            Secret.wrap(value)&.reveal.to_s
          rescue StandardError => e
            raise ConfigError.new("ssl: could not obtain key_password (#{e.class})"), cause: nil
          end

          def readable!(path, name)
            return if File.file?(path) && File.readable?(path)
            raise ConfigError, "ssl: #{name} #{path.inspect} is not a readable file"
          end

          def summarize(options)
            parts = []
            parts << (options[:ssl_context] ? "ssl_context=#{options[:ssl_context].respond_to?(:call) ? "callable" : "custom"}" : "ca=#{options[:ca_file] || options[:ca_path] || "system"}")
            parts << "client_cert=#{options[:cert_file]}" if options[:cert_file]
            parts << "key_password=#{Secret::MASK}" if options[:key_password]
            parts.join(" ")
          end

          def warn_insecure(logger)
            unless verify?
              logger.warn(self) {"TLS certificate verification is disabled (ssl: {verify: false}); do not use this in production"}
            end
            if verify? && !@hostname_verification
              logger.warn(self) {"TLS host name verification is disabled (ssl: {hostname_verification: false})"}
            end
          end
        end

        # Holds the SSLContext a Config hands to new connections and replaces it when the TLS files changed (or the
        # ssl_context callable returns another). The Config is frozen; this object is its one mutable part.
        class Reloader
          def initialize(initial:, builder:, files:, interval:, logger:, clock:)
            @context = initial
            @builder = builder
            @files = files.freeze
            @interval = interval
            @logger = logger
            @clock = clock
            @mutex = Mutex.new
            @signature = signature
            @failed_signature = nil
            @next_check = @clock.call + @interval.to_f
          end

          def current = @context

          def inspect = "#<#{self.class.name}>"

          def fetch
            return @context if @interval.nil?
            now = @clock.call
            return @context if now < @next_check
            @mutex.synchronize do
              return @context if now < @next_check
              @next_check = now + @interval
              reload
            end
            @context
          end

          private

          def reload
            current = signature
            return if @files.any? && (current == @signature || current == @failed_signature)
            context = @builder.call
            @context = context
            @signature = current
            @failed_signature = nil
            @logger.info(self) {"TLS context reloaded#{" (changed: #{@files.join(", ")})" if @files.any?}"} if current != :none
          rescue StandardError => e
            @failed_signature = current
            @logger.warn(self) {"TLS context reload failed, keeping the previous one (#{e.class}: #{e.message})"}
          end

          def signature
            return :none if @files.empty?
            @files.map do |path|
              stat = File.stat(path)
              [stat.mtime, stat.size, stat.ino]
            rescue SystemCallError
              nil
            end
          end

        end

        # Dials host:port and returns a handshaken SSLSocket. Raises TlsError for certificate and protocol
        # failures, SecurityProtocolMismatchError when the peer answers with something that is not TLS, ConnectionClosedError
        # when it closes during the handshake (ambiguous; Connection escalates a streak of them), and the usual socket errors
        # (SystemCallError, SocketError) for connect problems.
        def self.connect(config, host, port, connect_timeout:, tcp: nil)
          context = config.connection_context # (checks for rotated files; before dialing, so a failure leaks no socket)
          tcp ||= plain_socket(host, port, connect_timeout)
          ssl = nil
          begin
            # Building the SSLSocket can fail too (a supplied ssl_context whose certificate and key do not match):
            # that is a TlsError, and the TCP socket is closed like after a failed handshake.
            ssl = OpenSSL::SSL::SSLSocket.new(tcp, context)
            ssl.sync = true
            ssl.sync_close = true
            # SNI must not carry an IP literal (RFC 6066).
            ssl.hostname = host unless ip_literal?(host)
            if config.hostname_verification || !context.verify_hostname || ssl.hostname.nil?
              ssl.connect
            else
              handshake_without_host_name_check(ssl, tcp)
            end
            ssl.post_connection_check(host) if context.verify_mode != OpenSSL::SSL::VERIFY_NONE && config.hostname_verification
          rescue Exception => e # rubocop:disable Lint/RescueException
            [ssl, tcp].each do |io|
              io&.close
            rescue IOError, SystemCallError, OpenSSL::SSL::SSLError
              nil
            end
            raise translate(e, host, port)
          end
          ssl
        end

        # `ssl.connect`, except that a supplied context with verify_hostname: true does not compare the certificate
        # with the host name (the config said `hostname_verification: false`; the context is the caller's object and
        # stays untouched, and OpenSSL::SSL::SSLContext cannot be copied). OpenSSL compares with the socket's
        # `hostname` while the handshake completes, but only the ClientHello needs it (SNI): so the handshake runs
        # step by step and the hostname is dropped once the ClientHello is out.
        def self.handshake_without_host_name_check(ssl, tcp)
          loop do
            case ssl.connect_nonblock(exception: false)
            when :wait_readable then tcp.wait_readable
            when :wait_writable then tcp.wait_writable
            else return
            end
            ssl.hostname = nil
          end
        end
        private_class_method :handshake_without_host_name_check

        def self.plain_socket(host, port, connect_timeout)
          socket = TCPSocket.new(host, port, connect_timeout: connect_timeout)
          socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
          socket.setsockopt(Socket::SOL_SOCKET, Socket::SO_KEEPALIVE, 1)
          socket
        end

        def self.ip_literal?(host)
          IPAddr.new(host)
          true
        rescue IPAddr::Error
          false
        end

        def self.translate(error, host, port)
          address = "#{host}:#{port}"
          case error
          when OpenSSL::SSL::SSLError
            if error.message.match?(NOT_TLS)
              mismatch(address, host, port, "answered with something that is not TLS during the TLS handshake " \
                "(#{error.message})")
            elsif error.message.match?(/unexpected eof|returned=[56]\b/i)
              closed_during_handshake(address, host, port, error.message)
            else
              TlsError.new("TLS handshake with #{address} failed: #{error.message}", host: host, port: port)
            end
          when EOFError, Errno::ECONNRESET, Errno::EPIPE
            closed_during_handshake(address, host, port, error.class.name)
          else
            error
          end
        end

        # A close during the handshake is ambiguous (a plaintext listener drops a ClientHello, but so does a
        # restarting broker): a transient ConnectionClosedError; Connection promotes a streak of them to a mismatch.
        def self.closed_during_handshake(address, host, port, detail)
          ConnectionClosedError.new("#{address} closed the connection during the TLS handshake (#{detail})",
            host: host, port: port, request_sent: false)
        end
        private_class_method :closed_during_handshake

        def self.mismatch(address, host, port, what)
          SecurityProtocolMismatchError.new(
            "#{address} #{what}. The listener probably does not speak TLS: check that security_protocol " \
            "(:ssl/:sasl_ssl for a TLS listener, :plaintext/:sasl_plaintext otherwise) matches the broker listener",
            host: host, port: port
          )
        end
        private_class_method :mismatch
      end
    end
  end
end
