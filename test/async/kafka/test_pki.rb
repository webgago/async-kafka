# frozen_string_literal: true

require "openssl"
require "tmpdir"
require "fileutils"

# Throw-away PKI for the TLS tests, generated with OpenSSL at runtime (EC keys: fast). Nothing is committed; the
# PEM files some tests need are written into a temp directory below tmp/ that is removed at exit.
module TestPki
  Entity = Struct.new(:key, :cert)

  module_function

  def build_cert(subject, key, issuer: nil, issuer_key: nil, san: nil, ca: false, usage: nil, days: 3650, not_before: nil)
    cert = OpenSSL::X509::Certificate.new
    cert.version = 2
    cert.serial = rand(2**62) + 1
    cert.subject = OpenSSL::X509::Name.parse("/CN=#{subject}")
    cert.issuer = issuer ? issuer.subject : cert.subject
    cert.public_key = key
    cert.not_before = not_before || (Time.now - 3600)
    cert.not_after = cert.not_before + days * 86_400
    factory = OpenSSL::X509::ExtensionFactory.new
    factory.subject_certificate = cert
    factory.issuer_certificate = issuer || cert
    cert.add_extension(factory.create_extension("basicConstraints", ca ? "CA:TRUE" : "CA:FALSE", true))
    cert.add_extension(factory.create_extension("keyUsage", ca ? "keyCertSign,cRLSign" : "digitalSignature,keyEncipherment", true))
    cert.add_extension(factory.create_extension("subjectAltName", san)) if san
    cert.add_extension(factory.create_extension("extendedKeyUsage", usage)) if usage
    cert.sign(issuer_key || key, OpenSSL::Digest.new("SHA256"))
    cert
  end

  def ec_key = OpenSSL::PKey::EC.generate("prime256v1")

  def authority(name)
    key = ec_key
    Entity.new(key, build_cert(name, key, ca: true))
  end

  def issue(ca, name, san: nil, usage: "serverAuth", not_before: nil, days: 3650)
    key = ec_key
    Entity.new(key, build_cert(name, key, issuer: ca.cert, issuer_key: ca.key, san: san, usage: usage,
      not_before: not_before, days: days))
  end

  # name => Entity. Built once per process.
  def entities
    @entities ||= begin
      ca = authority("async-kafka test CA")
      other = authority("async-kafka other CA")
      {
        ca: ca,
        other_ca: other,
        server: issue(ca, "localhost", san: "DNS:localhost,IP:127.0.0.1"),
        wrong_name: issue(ca, "other.example.test", san: "DNS:other.example.test"),
        untrusted_server: issue(other, "localhost", san: "DNS:localhost,IP:127.0.0.1"),
        expired_server: issue(ca, "localhost", san: "DNS:localhost,IP:127.0.0.1", not_before: Time.now - 7200, days: 0),
        client: issue(ca, "kafka-client", usage: "clientAuth"),
        rotated_client: issue(ca, "kafka-client-rotated", usage: "clientAuth"),
        untrusted_client: issue(other, "kafka-client", usage: "clientAuth")
      }
    end
  end

  def [](name) = entities.fetch(name)

  # A server-side SSLContext for `name`. client_auth: :none, :optional or :required (clients are verified
  # against the test CA).
  def server_context(name = :server, client_auth: :none, min_version: nil, servername: nil)
    entity = self[name]
    context = OpenSSL::SSL::SSLContext.new
    context.cert = entity.cert
    context.key = entity.key
    context.min_version = min_version if min_version
    case client_auth
    when :required then context.verify_mode = OpenSSL::SSL::VERIFY_PEER | OpenSSL::SSL::VERIFY_FAIL_IF_NO_PEER_CERT
    when :optional then context.verify_mode = OpenSSL::SSL::VERIFY_PEER
    end
    store = OpenSSL::X509::Store.new
    store.add_cert(self[:ca].cert)
    context.cert_store = store
    context.servername_cb = servername if servername
    context
  end

  # Client-side ssl: options (a Hash) trusting the test CA by default.
  def client_options(ca: :ca, cert: nil, **extra)
    options = {ca_file: pem(ca)}
    if cert
      options[:cert_file] = pem(cert, chain: false)
      options[:key_file] = key_pem(cert)
    end
    options.merge(extra)
  end

  def dir
    @dir ||= Dir.mktmpdir("async-kafka-pki", tmp_root).tap do |path|
      at_exit {FileUtils.remove_entry(path, true)}
    end
  end

  def tmp_root
    root = File.expand_path("../../../tmp", __dir__)
    FileUtils.mkdir_p(root)
    root
  end

  def pem(name, chain: false)
    path = File.join(dir, "#{name}.pem")
    File.write(path, self[name].cert.to_pem) unless File.exist?(path)
    path
  end

  def key_pem(name)
    path = File.join(dir, "#{name}.key")
    File.write(path, self[name].key.to_pem, perm: 0o600) unless File.exist?(path)
    path
  end

  def encrypted_key_pem(name, password)
    path = File.join(dir, "#{name}.#{OpenSSL::Digest::SHA256.hexdigest(password)[0, 8]}.enc.key")
    cipher = OpenSSL::Cipher.new("aes-256-cbc")
    File.write(path, self[name].key.to_pem(cipher, password), perm: 0o600) unless File.exist?(path)
    path
  end
end
