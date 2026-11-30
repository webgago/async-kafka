# frozen_string_literal: true

require_relative "../errors"

module Async
  module Kafka
    class Admin
      # A delegation token (KIP-48) as the broker reports it. `hmac` is the token's secret (binary String): treat it
      # like a password. A client signs in with the token through SCRAM: username `token_id`, password
      # `#password`, and `tokenauth: true` (see Security::Sasl::Config). `inspect` and `to_s` never show the hmac.
      #
      # owner / requester:: "Type:name" principals ("User:alice"); requester is nil from a broker older than 3.3
      # renewers::          Array of "Type:name" principals allowed to renew the token
      # issue_time / expiry_time / max_time::  Time; the token cannot be renewed past max_time
      DelegationToken = Data.define(:token_id, :hmac, :owner, :requester, :issue_time, :expiry_time, :max_time,
        :renewers) do
        # The token's hmac in Base64: what kafka-delegation-tokens.sh and the Java client use as the SCRAM password.
        def password = [hmac].pack("m0")

        def inspect = "#<data #{self.class.name} token_id=#{token_id.inspect} owner=#{owner.inspect} " \
          "expiry_time=#{expiry_time.inspect} hmac=[FILTERED]>"

        def to_s = inspect
        def pretty_print(pp) = pp.text(inspect)
      end

      # Delegation token administration. Needs a broker with `delegation.token.secret.key` set, and a connection
      # that did not itself authenticate with a delegation token or over PLAINTEXT/one-way TLS (the broker refuses
      # token requests there with Errors::DelegationTokenRequestNotAllowed). The requests go to any broker, with the admin's retry budget (`timeout:` per call).
      #
      #   token = admin.create_delegation_token(renewers: ["User:app"], max_lifetime: 7 * 24 * 3600)
      #   Async::Kafka::Producer.new(bootstrap_servers: servers, security_protocol: :sasl_ssl, ssl: {...},
      #     sasl: {mechanism: :scram_sha_256, username: token.token_id, password: token.password, tokenauth: true})
      module DelegationTokens
        # Creates a token owned by the authenticated principal. `renewers` are "Type:name" principals (or
        # [type, name] pairs) that may renew it besides the owner; `max_lifetime` is in seconds (nil: the broker's
        # delegation.token.max.lifetime.ms). Returns a DelegationToken.
        def create_delegation_token(renewers: [], max_lifetime: nil, timeout: nil)
          check_open!
          raise ConfigError, "renewers must be an Array" unless renewers.is_a?(Array)
          klass = Protocol::Messages::CreateDelegationTokenRequest
          members = renewers.map {|r| principal(klass::CreatableRenewers, r)}
          lifetime = period_ms(max_lifetime, :max_lifetime)
          response = delegation_request(klass, "CreateDelegationToken", timeout, idempotent: false) do |version|
            # the owner fields exist from v3 on (null: the authenticated principal owns the token); older versions
            # refuse them
            owner = version >= 3 ? {owner_principal_type: nil, owner_principal_name: nil} : {}
            klass.new(renewers: members, max_lifetime_ms: lifetime, **owner)
          end
          DelegationToken.new(token_id: response.token_id, hmac: response.hmac.b.freeze,
            owner: "#{response.principal_type}:#{response.principal_name}",
            requester: requester(response.token_requester_principal_type, response.token_requester_principal_name),
            issue_time: time(response.issue_timestamp_ms), expiry_time: time(response.expiry_timestamp_ms),
            max_time: time(response.max_timestamp_ms), renewers: renewers.map {|r| principal_name(r)}.freeze)
        end

        # Extends the token's expiry by `period` seconds (nil: by the broker's default, up to the token's max time)
        # and returns the new expiry Time. `hmac` is a DelegationToken or its hmac bytes. The owner and the
        # token's renewers may renew it.
        def renew_delegation_token(hmac, period = nil, timeout: nil)
          check_open!
          request = Protocol::Messages::RenewDelegationTokenRequest.new(hmac: token_hmac(hmac),
            renew_period_ms: period_ms(period, :period))
          time(delegation_request(request.class, "RenewDelegationToken", timeout) {request}.expiry_timestamp_ms)
        end

        # Expires the token in `period` seconds (nil or a negative number: right away) and returns its new expiry
        # Time. `hmac` is a DelegationToken or its hmac bytes.
        def expire_delegation_token(hmac, period = nil, timeout: nil)
          check_open!
          request = Protocol::Messages::ExpireDelegationTokenRequest.new(hmac: token_hmac(hmac),
            expiry_time_period_ms: period_ms(period, :period))
          time(delegation_request(request.class, "ExpireDelegationToken", timeout, idempotent: false) {request}.expiry_timestamp_ms)
        end

        # The tokens the principal may see: its own and those it is a renewer of (with `owners:` an Array of
        # "Type:name" principals, only those owners' tokens, as far as the principal may describe them). Returns an
        # Array of DelegationToken.
        def describe_delegation_tokens(owners: nil, timeout: nil)
          check_open!
          raise ConfigError, "owners must be an Array or nil" unless owners.nil? || owners.is_a?(Array)
          klass = Protocol::Messages::DescribeDelegationTokenRequest::DescribeDelegationTokenOwner
          request = Protocol::Messages::DescribeDelegationTokenRequest.new(owners: owners&.map {|o| principal(klass, o)})
          response = delegation_request(request.class, "DescribeDelegationToken", timeout) {request}
          response.tokens.map do |t|
            DelegationToken.new(token_id: t.token_id, hmac: t.hmac.b.freeze, owner: "#{t.principal_type}:#{t.principal_name}",
              requester: requester(t.token_requester_principal_type, t.token_requester_principal_name),
              issue_time: time(t.issue_timestamp), expiry_time: time(t.expiry_timestamp), max_time: time(t.max_timestamp),
              renewers: t.renewers.map {|r| "#{r.principal_type}:#{r.principal_name}"}.freeze)
          end
        end

        private

        # Token requests are answered by any broker (the token store is in the metadata log). Retried like the other
        # admin calls (see the Admin class comment) within `timeout:` (default api_timeout). Creating a token and
        # expiring one are not repeated when the request may already have been applied (a lost response would
        # leave a second token, or turn the repeat into DELEGATION_TOKEN_EXPIRED); describing and renewing are.
        # The block builds the request for the negotiated version.
        def delegation_request(klass, context, timeout, idempotent: true)
          retrying(context, budget_for(timeout), idempotent: idempotent) do |attempt, left|
            node = @cluster.refresh_metadata!(force: attempt > 1).brokers.keys.first or
              raise NoBrokerAvailableError, "#{context}: the metadata lists no broker"
            version = @cluster.connection(node).version_for(klass)
            response = @cluster.request(node, yield(version), version: version, timeout: left)
            Errors.raise_for(response.error_code, context)
            response
          end
        end

        def principal(klass, value)
          type, name = principal_parts(value)
          klass.new(principal_type: type, principal_name: name)
        end

        def principal_name(value) = principal_parts(value).join(":")

        def principal_parts(value)
          parts = value.is_a?(Array) ? value : value.to_s.split(":", 2)
          unless parts.size == 2 && parts.all? {|p| p.is_a?(String) && !p.empty?}
            raise ConfigError, "a principal must be \"Type:name\" (\"User:alice\") or [type, name] (got #{value.inspect})"
          end
          parts
        end

        def token_hmac(value)
          bytes = value.respond_to?(:hmac) ? value.hmac : value
          raise ConfigError, "hmac must be a DelegationToken or the token's hmac bytes" unless bytes.is_a?(String) && !bytes.empty?
          bytes.b
        end

        # Seconds (nil or negative: the broker's default / right now) to the milliseconds of the wire; -1 for those.
        def period_ms(seconds, name)
          return -1 if seconds.nil?
          raise ConfigError, "#{name} must be a number of seconds or nil (got #{seconds.inspect})" unless seconds.is_a?(Numeric)
          seconds.negative? ? -1 : (seconds * 1000).round
        end

        def requester(type, name) = type.to_s.empty? ? nil : "#{type}:#{name}"
        def time(ms) = Time.at(Rational(ms, 1000))
      end
    end
  end
end
