# frozen_string_literal: true

require_relative "security_support"

# RFC 4013 section 3 examples, plus the stringprep rules around them. The SCRAM proofs were computed with Python's
# hashlib/hmac (the same reference as security_scram.rb) over the RFC 7677 exchange, with the prepared password.
describe "Async::Kafka::Security::Sasl::Saslprep" do
  Prep = Async::Kafka::Security::Sasl::Saslprep

  it "maps the RFC 4013 examples" do
    expect(Prep.call("I\u{AD}X")).to be == "IX"       # SOFT HYPHEN mapped to nothing
    expect(Prep.call("user")).to be == "user"
    expect(Prep.call("USER")).to be == "USER"         # case is kept
    expect(Prep.call("\u{AA}")).to be == "a"          # NFKC
    expect(Prep.call("\u{2168}")).to be == "IX"         # NFKC
  end

  it "rejects the RFC 4013 error examples" do
    expect {Prep.call("\u0007")}.to raise_exception(Prep::Prohibited)   # control character
    expect {Prep.call("\u{627}" + "1")}.to raise_exception(Prep::Prohibited) # RandALCat must also end with RandALCat
  end

  it "maps non-ASCII spaces to U+0020 and drops zero-width characters" do
    expect(Prep.call("a\u{A0}b\u{3000}c")).to be == "a b c"
    expect(Prep.call("a\u{200B}b\u{FE0F}c")).to be == "abc"
  end

  it "prohibits control, private use, non-character, tagging and display-changing code points" do
    ["\u007F", "\u0085", "\u{6DD}", "\u{E000}", "\u{F0000}", "\u{FDD0}", "\u{1FFFF}", "\u{FFF9}", "\u{2FF0}", "\u{202E}",
      "\u{E0001}", "\u{2028}"].each do |text|
      expect {Prep.call("a#{text}b")}.to raise_exception(Prep::Prohibited)
    end
  end

  it "applies the bidirectional rule" do
    expect(Prep.call("\u{627}1\u{628}")).to be == "\u{627}1\u{628}" # starts and ends with RandALCat
    expect {Prep.call("\u{5D0}a\u{5D1}")}.to raise_exception(Prep::Prohibited) # RandALCat mixed with LCat
    expect {Prep.call("1\u{627}")}.to raise_exception(Prep::Prohibited)
  end

  it "allows unassigned code points (query-string rule)" do
    expect(Prep.call("a\u{378}b")).to be == "a\u{378}b"
  end

  it "leaves ASCII text byte for byte and never quotes the input in the error" do
    text = "p@ss=w0rd, ~!"
    expect(Prep.call(text)).to be == text
    error = (Prep.call("secret\u0007") rescue $!)
    expect(error.message.include?("secret")).to be == false
  end
end

describe "SCRAM with saslprep: true" do
  Scram = Async::Kafka::Security::Sasl::Scram

  def config(user, password, mechanism: :scram_sha_256, saslprep: true)
    AKS::Security::Sasl::Config.new(mechanism: mechanism, username: user, password: password, saslprep: saslprep)
  end

  def final_for(password, user: "user")
    client = Scram.new(config(user, password), nonce: -> {"rOprNGfwEbeRWgbNEkqO"})
    client.initial_response
    client.receive("r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
  end

  def proof(final) = final[/p=(.*)\z/, 1]

  it "proves a non-ASCII password in its prepared form" do
    expect(proof(final_for("I\u{AD}X"))).to be == "Ccfz+MPysZ5YsRatnfoQRtOYQ0RquqCRk+EhNl23pFE="
    expect(proof(final_for("\u{2168}"))).to be == "Ccfz+MPysZ5YsRatnfoQRtOYQ0RquqCRk+EhNl23pFE="
    # decomposed e + acute followed by ROMAN NUMERAL NINE: the same as the NFKC text "\u{E9}IX"
    expect(proof(final_for("e\u{301}\u{2168}"))).to be == "hlTAOjtsgqvHUdwC+yBG12ivTo3Wdof91RI2dvNbDOc="
  end

  it "keeps an ASCII password unchanged" do
    expect(proof(final_for("pencil"))).to be == "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
  end

  it "prepares the user name before escaping it" do
    expect(Scram.new(config("\u{2168}=,", "p"), nonce: -> {"n"}).initial_response).to be == "n,,n=IX=3D=2C,r=n"
  end

  it "refuses prohibited credentials when the configuration is built, without quoting them" do
    error = (config("user", "hunter\u0007two") rescue $!)
    expect(error).to be_a(Async::Kafka::ConfigError)
    expect(error.message).to be =~ /password/
    expect(error.message.include?("hunter")).to be == false
    expect {config("us\u0000er", "p")}.to raise_exception(Async::Kafka::ConfigError)
    expect {config("user", "p\u0007", mechanism: :scram_sha_512)}.to raise_exception(Async::Kafka::ConfigError)
  end

  it "refuses a prohibited password from a callable when it is resolved" do
    cfg = AKS::Security::Sasl::Config.new(mechanism: :scram_sha_256, username: "u", password: -> {"x\u0007"}, saslprep: true)
    expect {cfg.password}.to raise_exception(Async::Kafka::ConfigError)
  end

  it "is off by default: raw UTF-8 bytes, prohibited characters accepted (Java client parity)" do
    cfg = config("ju\u0308rgen", "\u2168\u0007", saslprep: false)
    expect(cfg.saslprep).to be == false
    expect(cfg.username).to be == "ju\u0308rgen"
    expect(cfg.password).to be == "\u2168\u0007"
    expect(AKS::Security::Sasl::Config.new(mechanism: :scram_sha_256, username: "u", password: "p").saslprep).to be == false
  end

  it "rejects a non-boolean saslprep and saslprep with PLAIN" do
    expect {config("u", "p", saslprep: "yes")}.to raise_exception(Async::Kafka::ConfigError)
    expect {config("u", "p", mechanism: :plain)}.to raise_exception(Async::Kafka::ConfigError)
  end
end
