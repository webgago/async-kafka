# frozen_string_literal: true

require_relative "group_support"

R2 = Async::Kafka::Consumer::Group::Re2Pattern unless defined?(R2)

describe "Async::Kafka::Consumer::Group::Re2Pattern" do
  def translated(*patterns) = R2.translate(patterns)

  it "wraps the patterns in one anchored alternation" do
    expect(translated(/orders-.*/)).to be == ["^(?:(?:orders-.*))$", nil]
    expect(translated(/a|b/, /c\d+/)).to be == ["^(?:(?:a|b)|(?:c\\d+))$", nil]
  end

  it "translates the i option as (?i:...)" do
    expect(translated(/Orders.*/i).first).to be == "^(?:(?:(?i:Orders.*)))$"
  end

  it "accepts classes, POSIX classes, groups and greedy and lazy quantifiers" do
    [/t[a-z0-9._-]+/, /x[^x]\d*/, /y[[:alpha:]]+/, /a(?:ab|cd){2,3}/, /b(a)+?b*?c??/, /^t\.\w+$/, /\//].each do |pattern|
      regex, reason = translated(pattern)
      expect([pattern, reason]).to be == [pattern, nil]
      expect(regex).not.to be_nil
    end
  end

  it "gives a reason for what is not the same in RE2" do
    {
      /a/m => "option m", /a b/x => "option x", /(?<=a)b/ => "(?<", /(?=a)b/ => "(?=", /(?!a)b/ => "(?!", /(?>a)/ => "(?>",
      /(?<name>a)/ => "(?<", /(?i)a/ => "(?i", /(a)\1/ => "\\1", /a++/ => "possessive", /a*+/ => "possessive",
      /\Aa\z/ => "\\A", /a\b/ => "\\b", /\h/ => "\\h", /\p{Alpha}/ => "\\p", /a{,3}/ => "not a quantifier",
      /a{2}?/ => "followed by ? or +", /a{1001}/ => "1000", /é/ => "non-ASCII", /[a&&b]/ => "&&", /[a[bc]]/ => "nested"
    }.each do |pattern, text|
      regex, reason = translated(pattern)
      expect([pattern, regex]).to be == [pattern, nil]
      expect([pattern, reason.include?(text)]).to be == [pattern, true]
    end
  end

  it "sends a pattern only when it cannot match an internal topic (a name starting with _)" do
    [/orders\..*/, /^payments-/, /a|b/, /orders-.*/i, /_audit.*/, /__consumer_.*/, /\.x/].each do |pattern|
      expect([pattern, translated(pattern).last]).to be == [pattern, nil]
    end
    [/.*/, /.*-events/, /[a-z]+/, /\w+/, /a|.*/, /(a|b)c/, /a?b/, /a*b/, /a{0,2}b/, /^.*x/].each do |pattern|
      regex, reason = translated(pattern)
      expect([pattern, regex]).to be == [pattern, nil]
      expect([pattern, reason.include?("internal topics")]).to be == [pattern, true]
    end
    expect(translated(/orders.*/, /.*x/).first).to be_nil # every pattern must qualify
  end

  it "refuses the whole set when one pattern cannot be translated" do
    regex, reason = translated(/ok.*/, /(?=x)y/)
    expect(regex).to be_nil
    expect(reason).to be(:include?, "/(?=x)y/")
  end

  it "means the same as the Ruby pattern on topic names (full match)" do
    topics = %w[orders orders-eu x-orders orders. a1 a2 b1 Orders-A abc]
    [/orders/, /orders.*/, /orders-?.*/, /a[ab]\d?/, /a|b1/, /orders(-eu)?/, /Orders-a/i, /a[[:alpha:]]+/, /a\w+-\w+/].each do |pattern|
      regex, = translated(pattern)
      theirs = Regexp.new("\\A(?:#{regex})\\z")
      expected = topics.select {|t| /\A(?:#{pattern.source})\z/i.match?(t) == true && (pattern.options & 1).positive? || /\A(?:#{pattern.source})\z/.match?(t) && (pattern.options & 1).zero?}
      expect([pattern, topics.select {|t| theirs.match?(t)}]).to be == [pattern, expected]
    end
  end
end

# subscribe(/regex/) with group_protocol: :consumer: the broker resolves it (ConsumerGroupHeartbeat v1).
describe "Async::Kafka::Consumer groups: broker-side regex subscriptions (KIP-848)" do
  def cp_consumer(broker, name, **options) = gt_consumer(broker, name, group_protocol: :consumer, **options)

  def requests(broker) = broker.requests_for(68).map(&:message)

  def pump(consumers, seconds: 5, &done)
    ct_until(seconds) do
      Array(consumers).each {|c| c.poll(timeout: 0.01)}
      done.call
    end
  end

  def topic_names(consumer) = consumer.assignment.map(&:topic).uniq.sort

  it "sends the regex instead of resolving it, and consumes what the broker assigns" do
    gt_run(topics: {"orders" => 2, "orders-eu" => 2, "other" => 1}) do |broker, _coordinator, _events|
      logger = GtRecordingLogger.new
      consumer = cp_consumer(broker, "c1", logger: logger)
      consumer.subscribe([/orders.*/])
      expect(pump(consumer) {consumer.assignment.size == 4}).to be == true
      expect(topic_names(consumer)).to be == %w[orders orders-eu]
      first = requests(broker).first
      expect(first.subscribed_topic_regex).to be == "^(?:(?:orders.*))$"
      expect(first.subscribed_topic_names).to be == []
      expect(broker.requests_for(68).map(&:version).uniq).to be == [1]
      expect(requests(broker).drop(1).all? {|m| m.subscribed_topic_regex.nil? && m.subscribed_topic_names.nil?}).to be == true
      expect(broker.requests_for(3).size).to be <= 2 # (the bootstrap and the id lookup; no pattern resolution per member)
      expect(logger.texts(:warn).grep(/subscription pattern/)).to be(:empty?)
      consumer.close
    end
  end

  it "sends explicit names next to the regex, and several patterns as one alternation" do
    gt_run(topics: {"audit" => 1, "a1" => 1, "b1" => 1, "c1" => 1}) do |broker, _coordinator, _events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe(["audit", /a\d/, /b.*/])
      expect(pump(consumer) {consumer.assignment.size == 3}).to be == true
      expect(topic_names(consumer)).to be == %w[a1 audit b1]
      first = requests(broker).first
      expect(first.subscribed_topic_names).to be == ["audit"]
      expect(first.subscribed_topic_regex).to be == "^(?:(?:a\\d)|(?:b.*))$"
      consumer.close
    end
  end

  it "translates the i option" do
    gt_run(topics: {"orders" => 1}) do |broker, _coordinator, _events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe([/ORDERS/i])
      expect(requests(broker).first&.subscribed_topic_regex || pump(consumer) {!requests(broker).empty?} && requests(broker).first.subscribed_topic_regex).to be == "^(?:(?:(?i:ORDERS)))$"
      consumer.close
    end
  end

  it "picks up a topic created later without the member resolving anything" do
    gt_run(topics: {"a1" => 1}) do |broker, coordinator, _events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe([/a.*/])
      expect(pump(consumer) {consumer.assignment.size == 1}).to be == true
      broker.directory.topics["a2"] = broker.directory.topics["a1"].dup
      expect(pump(consumer) {consumer.assignment.size == 2 && consumer.group_state == :stable}).to be == true
      expect(requests(broker).count(&:subscribed_topic_regex)).to be == 1
      consumer.close
    end
  end

  it "sends a new regex when the subscription changes and an empty one when patterns are replaced by names" do
    gt_run(topics: {"a1" => 1, "b1" => 1, "c1" => 1}) do |broker, _coordinator, _events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe([/a.*/])
      expect(pump(consumer) {topic_names(consumer) == %w[a1]}).to be == true
      consumer.subscribe([/b.*/])
      expect(pump(consumer) {topic_names(consumer) == %w[b1]}).to be == true
      consumer.subscribe(["c1"])
      expect(pump(consumer) {topic_names(consumer) == %w[c1]}).to be == true
      sent = requests(broker).filter_map(&:subscribed_topic_regex)
      expect(sent).to be == ["^(?:(?:a.*))$", "^(?:(?:b.*))$", ""]
      expect(requests(broker).filter_map(&:subscribed_topic_names).last).to be == ["c1"]
      consumer.close
    end
  end

  it "rejoins with the regex after the membership was lost" do
    gt_run(topics: {"a1" => 1, "a2" => 1}) do |broker, coordinator, _events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe([/a.*/])
      expect(pump(consumer) {consumer.assignment.size == 2}).to be == true
      coordinator.expire_consumer("g", consumer.member_id)
      expect(pump(consumer) {requests(broker).count(&:subscribed_topic_regex) == 2}).to be == true
      expect(pump(consumer) {consumer.assignment.size == 2 && consumer.group_state == :stable}).to be == true
      consumer.close
    end
  end

  [
    [/orders.*/m, "option m", %w[orders orders1]], [/orders.*/x, "option x", %w[orders orders1]],
    [/(?<!x)orders/, "(?<", %w[orders]], [/orders(?=1)\d/, "(?=", %w[orders1]], [/\Aorders\z/, "\\A", %w[orders]],
    [/orders\d++/, "possessive", %w[orders1]]
  ].each do |pattern, text, names|
    it "resolves #{pattern.inspect} on the client and logs why (#{text})" do
      gt_run(topics: {"orders" => 1, "orders1" => 1, "other" => 1}) do |broker, _coordinator, _events|
        logger = GtRecordingLogger.new
        consumer = cp_consumer(broker, "c1", logger: logger)
        consumer.subscribe([pattern])
        expect(pump(consumer) {consumer.assignment.size == names.size}).to be == true
        first = requests(broker).first
        expect(first.subscribed_topic_regex).to be_nil
        expect(first.subscribed_topic_names).to be == names
        warning = logger.texts(:warn).find {|line| line.include?("on the client")}
        expect(warning).not.to be_nil
        expect(warning).to be(:include?, text)
        consumer.close
      end
    end
  end

  it "resolves a pattern that could match internal topics (/.*/, a leading class) on the client, and logs why" do
    gt_run(topics: {"a1" => 1, "b1" => 1, "_hidden" => 1}) do |broker, _coordinator, _events|
      logger = GtRecordingLogger.new
      consumer = cp_consumer(broker, "c1", logger: logger)
      consumer.subscribe([/.*/])
      expect(pump(consumer) {!requests(broker).empty?}).to be == true
      first = requests(broker).first
      expect(first.subscribed_topic_regex).to be_nil
      expect(first.subscribed_topic_names).to be(:include?, "a1")
      expect(logger.texts(:warn).any? {|line| line.include?("internal topics")}).to be == true
      consumer.close
    end
  end

  it "resolves on the client when one of several patterns cannot be translated" do
    gt_run(topics: {"a1" => 1, "b1" => 1, "c1" => 1}) do |broker, _coordinator, _events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe([/a.*/, /b(?=1)\d/])
      expect(pump(consumer) {consumer.assignment.size == 2}).to be == true
      expect(requests(broker).first.subscribed_topic_regex).to be_nil
      expect(requests(broker).first.subscribed_topic_names).to be == %w[a1 b1]
      consumer.close
    end
  end

  it "resolves on the client, with an info line, when the broker does not speak ConsumerGroupHeartbeat v1" do
    gt_run(topics: {"a1" => 1, "b1" => 1}, broker_options: {ranges: gt_heartbeat_v0}) do |broker, _coordinator, _events|
      logger = GtRecordingLogger.new
      consumer = cp_consumer(broker, "c1", logger: logger)
      consumer.subscribe([/a.*/])
      expect(pump(consumer) {consumer.assignment.size == 1}).to be == true
      expect(requests(broker).first.subscribed_topic_names).to be == %w[a1]
      expect(broker.requests_for(68).map(&:version).uniq).to be == [0]
      expect(logger.texts(:info).any? {|line| line.include?("on the client") && line.include?("v0")}).to be == true
      consumer.close
    end
  end

  it "falls back to the client when the broker refuses the regex (INVALID_REGULAR_EXPRESSION), and says so" do
    gt_run(topics: {"a1" => 1, "b1" => 1}) do |broker, coordinator, _events|
      coordinator.consumer_reject_regex = true
      logger = GtRecordingLogger.new
      consumer = cp_consumer(broker, "c1", logger: logger)
      consumer.subscribe([/a.*/])
      expect(pump(consumer) {consumer.assignment.size == 1}).to be == true
      sent = requests(broker)
      expect(sent.first.subscribed_topic_regex).not.to be_nil
      expect(sent.last.subscribed_topic_regex).to be_nil
      expect(sent.find {|m| m.subscribed_topic_regex.nil?}.subscribed_topic_names).to be == %w[a1]
      expect(logger.texts(:warn).any? {|line| line.include?("refused the subscription regex")}).to be == true
      consumer.close
    end
  end
end
