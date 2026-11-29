# frozen_string_literal: true

require_relative "consumer_support"

# The consumer's metadata freshness comes from the cluster's MetadataTracker: per topic, shared with the other clients.
describe "Async::Kafka::Consumer metadata freshness" do
  def asked_topics(broker) = broker.requests_for(3).map {|r| (r.message.topics || []).map(&:name).sort}

  it "renews its own topics although another client keeps refreshing a different topic of the shared cluster" do
    FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
      cluster = CK::Cluster.new(bootstrap_servers: [broker.address], metadata_min_age: 0, metadata_max_age: 0.3,
        request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **ct_options)
      begin
        consumer.assign([["a", 0]])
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
        first.assign([["a", 0], ["b", 0]])
        second.assign([["a", 0]])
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
end
