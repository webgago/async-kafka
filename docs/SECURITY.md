# Security

Reference for the TLS and SASL options. Start with the quick example below, then read on for the details.

## Quick example

TLS only, with a broker certificate that chains to your own CA:

```ruby
Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "broker:9093",
    security_protocol: :ssl, ssl: {ca_file: "/etc/kafka/ca.pem"}) do |producer|
    producer.produce_sync("orders", "payload")
  end
end
```

SASL over TLS with SCRAM:

```ruby
Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "broker:9095",
    security_protocol: :sasl_ssl, ssl: {ca_file: "/etc/kafka/ca.pem"},
    sasl: {mechanism: :scram_sha_512, username: "billing", password: ENV.fetch("KAFKA_PASSWORD")}) do |producer|
    producer.produce_sync("orders", "payload")
  end
end
```

## Protocols and mechanisms

All four Kafka security protocols work for `Cluster`, `Producer`, `Consumer`, `Async::Kafka.consume`/`Processor` and the
async-runner `consume`/`kafka_defaults` helpers: `:plaintext` (default), `:ssl`, `:sasl_plaintext` and `:sasl_ssl`,
with the SASL mechanisms PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER, including re-authentication
(KIP-368). **GSSAPI/Kerberos is not supported**, and neither are SASL delegation tokens.

The options are the same everywhere (they travel through `**cluster_options`), inline or as one prebuilt object (every option of every class, with its default, unit and Java equivalent, is listed in [OPTIONS.md](OPTIONS.md)):

```ruby
# TLS only (the broker's certificate must chain to a CA you trust)
Async::Kafka::Producer.new(bootstrap_servers: "broker:9093",
  security_protocol: :ssl, ssl: {ca_file: "/etc/kafka/ca.pem"})

# SASL_SSL with SCRAM; the password may be a callable, resolved on every (re)authentication
Async::Kafka::Consumer.new(bootstrap_servers: "broker:9095", group_id: "billing",
  security_protocol: :sasl_ssl,
  ssl: {ca_file: "/etc/kafka/ca.pem"},
  sasl: {mechanism: :scram_sha_512, username: "billing", password: -> {File.read("/run/secrets/kafka-pw").strip}})

# SASL_PLAINTEXT with PLAIN (credentials cross the network in clear: only on a trusted network)
sasl = {mechanism: :plain, username: "app", password: ENV.fetch("KAFKA_PASSWORD")}
Async::Kafka::Producer.new(bootstrap_servers: "broker:9094", security_protocol: :sasl_plaintext, sasl: sasl)

# OAUTHBEARER: the callable returns the JWT (a String, or Token.new(value:, extensions: {...}))
Async::Kafka.consume(["orders"], bootstrap_servers: "broker:9095", group_id: "billing", commit: :message,
  security_protocol: :sasl_ssl, ssl: {ca_file: "/etc/kafka/ca.pem"},
  sasl: {mechanism: :oauthbearer, token: -> {token_cache.fetch}, extensions: {"traceId" => "x"}}) {|m| handle(m)}

# Mutual TLS (the client certificate is the identity)
ssl = {ca_file: "ca.pem", cert_file: "client.crt", key_file: "client.key", key_password: -> {read_secret}}

# One prebuilt, immutable, validated object shared by a pool, a producer and consumers
security = Async::Kafka::Security.new(protocol: :sasl_ssl, ssl: ssl, sasl: sasl)
cluster  = Async::Kafka::Cluster.new(bootstrap_servers: "broker:9095", security: security)
producer = Async::Kafka::Producer.new(cluster: cluster)
```

With async-runner: `kafka_defaults bootstrap_servers: "...", security_protocol: :sasl_ssl, ssl: {...}, sasl: {...}`
(or the same keywords on `consume`).

**Options.** `security_protocol:` is `:plaintext`, `:ssl`, `:sasl_plaintext` or `:sasl_ssl`. `ssl:` (only with an SSL
protocol; `ssl: {}` means the system trust store, no client certificate) takes `ca_file`, `ca_path`, `cert_file` +
`key_file` (+ `key_password`, a String or callable), `verify` (default true; only `true` or `false` are accepted, `nil` or anything else raises `ConfigError` instead of turning verification off), `hostname_verification` (default true),
`min_version` (`:TLS1_2` default, or `:TLS1_3`), `ciphers`, and `ssl_context` (a ready `OpenSSL::SSL::SSLContext`
replaces all the others except `hostname_verification`, which also applies to it when it has `verify_hostname` set; it stays your
object, is not copied, frozen or changed, and its live `verify_mode` decides whether the broker is verified). `sasl:` (required with a SASL protocol) takes `mechanism`,
`username`/`password` (PLAIN, SCRAM; OAUTHBEARER rejects both), `authzid` (all mechanisms; for OAUTHBEARER it goes into the GS2 header, see below), `token`/`extensions` (OAUTHBEARER; the extensions of a returned `Token`
are validated like these, and the configuration keeps frozen copies), `saslprep` (SCRAM; default false, see SASLprep below), `scram_min_iterations` (default 4096) and
`scram_max_iterations` (default 1_000_000, at most 2**31-1): a SCRAM server that asks for a count outside the range
is refused before the key derivation runs, which would otherwise block the process. Contradictory combinations raise `Async::Kafka::ConfigError` (SASL options with a non-SASL protocol,
SSL options with `:plaintext`, unknown mechanism or option, missing credentials). `verify: false` is allowed and logs
a warning when the configuration is built; so does `hostname_verification: false`.

**Truststore.** Point `ca_file:` at the PEM file with your CA (several certificates in one file are fine) or
`ca_path:` at an OpenSSL hashed directory. With neither, the system store (OpenSSL's default paths) is used. A Java
truststore (`truststore.jks`/`.p12`) is not read: export the CA with
`keytool -exportcert -rfc -alias ca -keystore truststore.p12 > ca.pem`.

**Host name verification** checks the certificate against the host name the client actually dials: the bootstrap
host for bootstrap connections, the advertised `host:port` from the metadata for every other broker. Names match
`DNS` SANs (wildcards included) and IP addresses match `IP` SANs; SNI is sent for names, not for IP literals.
Advertised listeners must therefore carry names your certificates cover. A failure raises `Async::Kafka::TlsError`
(not a `ConnectionError`, so producers and consumers surface it instead of retrying).

**Authentication errors.** A rejected login raises `Async::Kafka::AuthenticationError` (`mechanism`, `host`, `port`,
`code`, the broker's `server_message`; never the secret). It is not retriable: `produce`/`poll`/`commit` raise it, a
producer batch fails with it. A mechanism the broker did not enable lists the ones it did. SCRAM verifies the server
signature (a server that does not know the password is refused) and refuses fewer than `scram_min_iterations`.
Credentials are sent as UTF-8: a String in another encoding (say ISO-8859-1) is transcoded, a binary String is taken
to hold UTF-8 bytes, and text that is invalid in its encoding is refused.

**SASLprep (`saslprep: true`, SCRAM only, off by default).** By default SCRAM user names and passwords are used as raw
UTF-8 bytes, exactly like Kafka's Java client and `kafka-configs`, which do not apply SASLprep: the broker stores
credentials derived from the raw bytes, so preparing them here would make a login fail where the Java client
succeeds (an NFD user name, a password with a compatibility character such as U+2168). Set `saslprep: true` only if
your credentials were created with a SASLprep-ing tool (RFC 5802/7677 style). Then the text goes through RFC 4013
(the stringprep profile of RFC 3454): non-ASCII spaces become U+0020, soft hyphens and other "mapped to nothing"
characters vanish, and the text is normalised to NFKC. Control characters, private-use and non-character code
points, tagging and display-changing characters, and strings that break the bidirectional rule (RFC 3454 section 6)
raise `ConfigError` when the configuration is built (for a callable `password:`, when it is called on
(re)authentication); the message names the field, never the value. Unassigned code points are allowed (the RFC's
"query string" rule). ASCII credentials without control characters are unchanged. `saslprep:` must be `true` or
`false` and is refused with PLAIN. The right-to-left and left-to-right tables follow a recent Unicode version
(Bidi_Class), not the Unicode 3.2 lists of the RFC, and NFKC uses the Unicode version of your Ruby: a handful of rare characters (for example CJK compatibility ideographs such as U+2F868) normalise differently from the Unicode 3.2 the RFC pins, as in most other SASLprep libraries. See OAUTHBEARER below for tokens.
Authorization failures (`TOPIC_/GROUP_/CLUSTER_/TRANSACTIONAL_ID_AUTHORIZATION_FAILED`) are non-retriable
`Async::Kafka::Errors::*` errors from `produce`, `poll`, `commit` and the Processor.

**OAUTHBEARER (OAuth 2.0 / OIDC).** `token:` is any callable returning the JWT (a String, or `Sasl::Token.new(value:, extensions:)`); it is called on every
(re)authentication and nothing is cached by the library itself, so a plain callable decides for itself when to refresh. For the common
OIDC client-credentials flow (Kafka's `sasl.oauthbearer.token.endpoint.url`) use the bundled provider, which is such a callable:

```ruby
provider = Async::Kafka::Security::OAuth::ClientCredentials.new(
  token_endpoint_url: "https://idp.example.com/oauth2/token", client_id: "billing", client_secret: -> {read_secret},
  scope: "kafka", ca_file: "/etc/kafka/idp-ca.pem")
Async::Kafka::Producer.new(bootstrap_servers: "broker:9095", security_protocol: :sasl_ssl, ssl: {ca_file: "/etc/kafka/ca.pem"},
  sasl: {mechanism: :oauthbearer, token: provider})
```

It POSTs `grant_type=client_credentials` (plus `scope` and `params:`) to the endpoint with HTTP Basic client authentication
(RFC 6749 section 2.3.1; `client_auth: :body` sends `client_id`/`client_secret` as form fields instead), reads `access_token` and
`expires_in` (falling back to the token's own `exp`; a token of unknown lifetime is never cached), and keeps the token. It is fetched
again once 80% of its lifetime has passed (`refresh_ratio:`, Java's `sasl.login.refresh.window.factor`), and straight away after the broker rejects it
(the SASL layer calls `provider.invalidate(token)`; only that token is dropped, never a newer one). Concurrent connections that need a token
share one request (single flight). `token_type`, when present, must be `bearer`. The request uses Net::HTTP, whose socket I/O the Ruby fiber
scheduler runs without blocking other fibers under Async (outside a reactor it blocks the caller); it never follows redirects. A plain `http://` endpoint is only accepted
for localhost, because the client secret is sent in the request. A failure (unreachable endpoint, timeout, 4xx/5xx, an `error` response, a missing `access_token`) raises
`Async::Kafka::AuthenticationError` ("could not obtain a token: the token endpoint answered 401 invalid_client ...") with no secret in it (the secret is
masked even if the endpoint echoes it), no `cause`, and nothing logged.

| Kafka (Java) setting | async-kafka |
| --- | --- |
| `sasl.oauthbearer.token.endpoint.url` | `token_endpoint_url:` |
| `sasl.oauthbearer.client.credentials.client.id` / `.client.secret` | `client_id:` / `client_secret:` (String or callable) |
| `sasl.oauthbearer.scope` | `scope:` |
| `sasl.login.connect.timeout.ms` / `sasl.login.read.timeout.ms` | `open_timeout:` / `read_timeout:` (seconds; also `write_timeout:`, and `timeout:` for the whole request) |
| `sasl.login.refresh.window.factor` | `refresh_ratio:` (default 0.8) |
| `sasl.login.retry.backoff.ms` | not needed: the next authentication retries the request |
| truststore of the endpoint | `ca_file:`, `ca_path:`, `verify:` |

JWT helpers: `Async::Kafka::Security::OAuth::Jwt.claims(token)`, `.expires_at(token)` and `.subject(token)` base64-decode the payload. They do
**not** verify the signature (the broker validates the token; the client only needs `exp` to schedule a refresh and `sub` for display), so never use them to trust a token.
`provider.principal` is the `sub` of the cached token.

`authzid:` with OAUTHBEARER is sent in the GS2 header of RFC 7628 / RFC 5801, `n,a=<authzid>,`, with `=` written `=3D` and `,` written `=2C`. Kafka's
broker may refuse an authorization id that differs from the token's principal.

**Mismatches.** A TLS client against a plaintext listener, or a plaintext client against a TLS listener, fails fast
with `Async::Kafka::SecurityProtocolMismatchError` (a `ConnectionError`, because a restarting broker looks the same)
whose message names the likely misconfiguration. A TLS 1.3 broker that rejects the client certificate does so after
the handshake, with a certificate alert (`certificate required`, `bad certificate`, ...): while the connection is
being set up that is raised as a non-retriable `Async::Kafka::TlsError` naming the client certificate, for every caller
of that connection attempt and for later ones. Only an early EOF or reset right after the handshake (the listener may
simply not be TLS, or it dropped the connection without an alert) keeps the retriable
`SecurityProtocolMismatchError` hint that mentions mutual TLS.

**Re-authentication (KIP-368).** When the broker announces a session lifetime (`connections.max.reauth.ms`) the
connection re-authenticates in place at 85-95% of it: requests in flight finish first, new requests wait in arrival
order and are sent in that order afterwards (idempotent ordering and group requests stay in order), and
SaslHandshake/SaslAuthenticate bypass the queue. A failed re-authentication closes the connection; waiting requests
fail with a retriable `ConnectionClosedError`, and the next attempt dials and authenticates from scratch. A long
backlog is released in chunks: once the next re-authentication is due the release pauses, what was released finishes,
the connection authenticates again, and the rest follows, so a replay never runs past the session lifetime.

Never logged: passwords, tokens, key passwords. `inspect`/`to_s` of the configuration show `[FILTERED]`.
Not supported: GSSAPI, delegation tokens, SASL extensions other than OAUTHBEARER's, certificate or credential reload
for TLS contexts while running (build a new `Security`/client), CRL/OCSP checks beyond what OpenSSL does by default.
