# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# The consumer's metadata freshness comes from the cluster's MetadataTracker: per topic, shared with the other clients.
describe "Async::Kafka::Consumer metadata freshness" do
  def asked_topics(broker) = broker.requests_for(3).map {|r| (r.message.topics || []).map(&:name).sort}

  it "renews its own topics although another client keeps refreshing a different topic of the shared cluster" do
    FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
      cluster = CK::Cluster.new(bootstrap_servers: [broker.address], metadata_min_age: 0, metadata_max_age: 0.3,
        request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **ct_options)
      begin
        consumer.assign([TP["a", 0]])
        expect(ct_until {asked_topics(broker).any? {|t| t == ["a"]}}).to be == true
        # Something else on the cluster refreshes "b" all the time: with one age for the whole snapshot "a" would
        # look young for ever and never be renewed.
        refreshes_of_a = -> {asked_topics(broker).count {|t| t.include?("a")}}
        before = refreshes_of_a.call
        busy = Async::Task.current.async do
          loop do
            cluster.refresh_metadata!(topics: ["b"], force: true)
            sleep 0.05
          end
        end
        expect(ct_until(3) {refreshes_of_a.call > before}).to be == true
        busy.stop
      ensure
        consumer.close
        cluster.close
      end
    end
  end

  it "releases its watches when it closes, and keeps those of another consumer of the cluster" do
    FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
      cluster = CK::Cluster.new(bootstrap_servers: [broker.address], request_timeout_overhead: 1)
      first = CK::Consumer.new(cluster: cluster, **ct_options)
      second = CK::Consumer.new(cluster: cluster, **ct_options)
      begin
        first.assign([TP["a", 0], TP["b", 0]])
        second.assign([TP["a", 0]])
        tracker = cluster.metadata_tracker
        expect(ct_until {tracker.watchers("a") == 2 && tracker.watchers("b") == 1}).to be == true
        first.close
        expect(tracker.watchers("a")).to be == 1
        expect(tracker.watching?("b")).to be == false
        second.close
        expect(tracker.watched).to be == []
      ensure
        first.close
        second.close
        cluster.close
      end
    end
  end

  describe "ad-hoc lookups" do
    def offsets_for(cluster)
      CK::Consumer::Offsets.new(cluster, isolation_level: 0, request_timeout: 1, retry_backoff: 0.01,
        retry_backoff_max: 0.05, api_timeout: 2, clock: -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)},
        random: Random)
    end

    it "does not run the full refresh when the topic is cached and fresh, whatever the age of the snapshot" do
      FakeBroker.run(topics: {"t" => 1, "other" => 1}) do |broker|
        clock = Class.new {attr_accessor :now; def call = @now}.new.tap {|c| c.now = 100.0}
        cluster = CK::Cluster.new(bootstrap_servers: [broker.address], clock: clock, metadata_max_age: 300,
          request_timeout_overhead: 1)
        offsets = offsets_for(cluster)
        begin
          cluster.metadata # full snapshot at t=100
          clock.now = 399
          cluster.refresh_metadata!(topics: ["t"], force: true) # "t" is 1 s old; the full snapshot is 299 s old
          clock.now = 401 # the full snapshot is 301 s old: `metadata` would run a full refresh
          before = broker.requests_for(3).size
          result = offsets.lookup({TP["t", 0] => CK::Consumer::Offsets::EARLIEST})
          expect(result.keys).to be == [TP["t", 0]]
          expect(broker.requests_for(3).size).to be == before # no Metadata request at all
        ensure
          offsets.close
          cluster.close
        end
      end
    end

    it "fetches only the topic, not all of them, when its metadata is older than metadata_max_age" do
      FakeBroker.run(topics: {"t" => 1, "other" => 1}) do |broker|
        clock = Class.new {attr_accessor :now; def call = @now}.new.tap {|c| c.now = 100.0}
        cluster = CK::Cluster.new(bootstrap_servers: [broker.address], clock: clock, metadata_max_age: 300,
          request_timeout_overhead: 1)
        offsets = offsets_for(cluster)
        begin
          cluster.metadata
          clock.now = 500
          before = broker.requests_for(3).size
          offsets.lookup({TP["t", 0] => CK::Consumer::Offsets::LATEST})
          requests = broker.requests_for(3).drop(before)
          expect(requests.map {|r| r.message.topics&.map(&:name)}).to be == [["t"]]
        ensure
          offsets.close
          cluster.close
        end
      end
    end
  end
end
