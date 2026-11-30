# frozen_string_literal: true

require_relative "processing_support"

describe "Cluster options given together with cluster:" do
  def with_cluster
    Sync do
      cluster = Async::Kafka::Cluster.new(bootstrap_servers: "shared.invalid:9092")
      yield cluster
    ensure
      cluster&.close
    end
  end

  def warnings(log) = log.at(:warn).map {|line| line[2]}

  it "warns once on a producer, naming every ignored option" do
    with_cluster do |cluster|
      log = PtLogger.new
      producer = Async::Kafka::Producer.new(cluster: cluster, connect_timeout: 3, metadata_min_age: 1, logger: log)
      expect(warnings(log).size).to be == 1
      expect(warnings(log).first).to be(:include?, "connect_timeout:, metadata_min_age:")
      expect(warnings(log).first).to be(:include?, "shared cluster keeps its own settings")
      producer.close(flush: false)
    end
  end

  it "warns once on a consumer" do
    with_cluster do |cluster|
      log = PtLogger.new
      consumer = Async::Kafka::Consumer.new(cluster: cluster, group_id: "g", connect_timeout: 3, logger: log)
      expect(warnings(log).size).to be == 1
      expect(warnings(log).first).to be(:include?, "connect_timeout:")
      consumer.close
    end
  end

  it "does not warn without cluster options, nor for client options such as client_id" do
    with_cluster do |cluster|
      log = PtLogger.new
      producer = Async::Kafka::Producer.new(cluster: cluster, client_id: "x", logger: log)
      consumer = Async::Kafka::Consumer.new(cluster: cluster, group_id: "g", logger: log)
      expect(warnings(log)).to be == []
      producer.close(flush: false)
      consumer.close
    end
  end

  it "does not warn when the client builds its own cluster" do
    Sync do
      log = PtLogger.new
      producer = Async::Kafka::Producer.new(bootstrap_servers: "x.invalid:9092", connect_timeout: 3, logger: log)
      expect(warnings(log)).to be == []
      producer.close(flush: false)
    end
  end
end
