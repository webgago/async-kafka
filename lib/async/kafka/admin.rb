# frozen_string_literal: true

require "async"

require_relative "errors"
require_relative "cluster"
require_relative "producer"
require_relative "retry"

module Async
  module Kafka
    # Topic administration: create, list and delete topics. Topics are never auto-created by this client, so a
    # first script usually starts here:
    #
    #   Async::Kafka::Admin.open(bootstrap_servers: "localhost:9092") do |admin|
    #     admin.create_topic("orders", partitions: 3, if_not_exists: true)
    #     admin.topics   # => [#<data Async::Kafka::Admin::TopicInfo name="orders", partitions=3, internal=false>, ...]
    #   end
    #
    # Like the other clients it must be used inside an Async reactor (`Sync { ... }`), and it closes the Cluster it
    # created itself (with `bootstrap_servers:`) but not one it was given (`cluster:`). Requests go to the cluster's
    # controller; when a broker answers NOT_CONTROLLER the metadata is refreshed and the request sent once more.
    class Admin
      # `partitions` is the partition count.
      TopicInfo = Data.define(:name, :partitions, :internal)

      def self.open(**options)
        admin = new(**options)
        begin
          yield admin
        ensure
          admin.close
        end
      end

      attr_reader :cluster

      # Either `bootstrap_servers:` ("host:port,host:port" or an Array) or an existing `cluster:` (which the admin
      # then does not close). Unknown options (request_timeout_overhead:, security_protocol:, ...) go to the Cluster.
      #
      # request_timeout::  seconds the broker may take to carry out one request (default 30)
      # metadata_wait::    seconds `create_topic` and `delete_topic` wait for the change to show in the metadata
      #                    (default 30); the call fails with the topic's own error when it does not
      def initialize(bootstrap_servers: nil, cluster: nil, client_id: "async-kafka-admin", request_timeout: 30,
        metadata_wait: 30, **cluster_options)
        raise ReactorRequiredError, "Async::Kafka::Admin must be created inside an Async reactor (Sync { ... })" unless
          Async::Task.current?
        raise ConfigError, "pass bootstrap_servers: or cluster:" if bootstrap_servers.nil? && cluster.nil?
        raise ConfigError, "pass either bootstrap_servers: or cluster:, not both" if bootstrap_servers && cluster
        raise ConfigError, "request_timeout must be a positive number" unless request_timeout.is_a?(Numeric) && request_timeout.positive?
        raise ConfigError, "metadata_wait must be a non-negative number" unless metadata_wait.is_a?(Numeric) && !metadata_wait.negative?

        @request_timeout_ms = (request_timeout * 1000).to_i
        @metadata_wait = metadata_wait
        @owns_cluster = cluster.nil?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, client_id: client_id, **cluster_options)
        @closed = false
      end

      # Creates a topic and returns nil once it shows in the metadata. Raises Errors::TopicAlreadyExists when it
      # exists, unless `if_not_exists: true`. `config` is a Hash of topic configs ({"retention.ms" => 86_400_000}).
      def create_topic(name, partitions: 1, replication_factor: 1, config: {}, if_not_exists: false)
        check_open!
        validate_name!(name)
        validate_count!(:partitions, partitions)
        validate_count!(:replication_factor, replication_factor)
        raise ConfigError, "config must be a Hash of topic configs" unless config.is_a?(Hash)

        configs = config.map do |key, value|
          Protocol::Messages::CreateTopicsRequest::CreatableTopicConfig.new(name: key.to_s, value: value.to_s)
        end
        topic = Protocol::Messages::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
          replication_factor: replication_factor, configs: configs)
        request = -> {Protocol::Messages::CreateTopicsRequest.new(topics: [topic], timeout_ms: @request_timeout_ms)}
        begin
          check_result(with_controller {|node| @cluster.request(node, request.call)}.topics.first, "CreateTopics #{name.inspect}")
        rescue Errors::TopicAlreadyExists
          raise unless if_not_exists
        end
        wait_for_metadata(name) {|info| info&.partitions&.any?}
        nil
      end

      # Every topic of the cluster, internal ones included, sorted by name.
      def topics
        check_open!
        @cluster.refresh_metadata!(force: true).topics.values.sort_by(&:name).map do |info|
          TopicInfo.new(name: info.name, partitions: info.partitions.size, internal: info.is_internal ? true : false)
        end
      end

      # Deletes a topic and returns nil once it is gone from the metadata. Raises Errors::UnknownTopicOrPartition
      # when it does not exist.
      def delete_topic(name)
        check_open!
        validate_name!(name)
        response = with_controller do |node|
          @cluster.request(node, delete_topics_request(name, @cluster.connection(node).version_for(Protocol::Messages::DeleteTopicsRequest)))
        end
        check_result(response.responses.first, "DeleteTopics #{name.inspect}")
        wait_for_metadata(name) {|info| info.nil? || info.error_code == Errors::Code::UNKNOWN_TOPIC_OR_PARTITION}
        nil
      end

      def close
        return self if @closed
        @closed = true
        @cluster.close if @owns_cluster
        self
      end

      def closed? = @closed

      private

      def check_open!
        raise ReactorRequiredError, "Async::Kafka::Admin must be used inside an Async reactor" unless Async::Task.current?
        raise StateError, "the admin client is closed" if @closed
      end

      def validate_name!(name)
        return if name.is_a?(String) && TopicPartition::TOPIC_NAME.match?(name) && name != "." && name != ".."
        raise ConfigError, "invalid topic name #{name.inspect} (1-249 characters of a-z A-Z 0-9 . _ -)"
      end

      def validate_count!(what, value)
        raise ConfigError, "#{what} must be a positive Integer (got #{value.inspect})" unless value.is_a?(Integer) && value.positive?
      end

      # Raises the Errors:: exception of a per-topic result, with the broker's own message when it sent one.
      def check_result(result, context)
        context = "#{context}: #{result.error_message}" if result.error_message && !result.error_code.zero?
        Errors.raise_for(result.error_code, context)
        result
      end

      # Sends to the controller (any broker when the metadata does not name one we know); on NOT_CONTROLLER the
      # metadata is refreshed and the request goes once more to the new controller.
      # DeleteTopics v6+ names topics in `topics` (DeleteTopicState); v1-v5 use `topic_names`, and the generated
      # request refuses the field that does not belong to the version, so build it for the negotiated one.
      def delete_topics_request(name, version)
        if version >= 6
          state = Protocol::Messages::DeleteTopicsRequest::DeleteTopicState.new(name: name)
          Protocol::Messages::DeleteTopicsRequest.new(topics: [state], timeout_ms: @request_timeout_ms)
        else
          Protocol::Messages::DeleteTopicsRequest.new(topic_names: [name], timeout_ms: @request_timeout_ms)
        end
      end

      def with_controller
        attempts = 0
        begin
          attempts += 1
          snapshot = @cluster.refresh_metadata!(force: attempts > 1)
          node = snapshot.brokers.key?(snapshot.controller_id) ? snapshot.controller_id : snapshot.brokers.keys.first
          response = yield node
          results = response.respond_to?(:topics) ? response.topics : response.responses
          raise Errors.exception_for(Errors::Code::NOT_CONTROLLER, "node #{node}") if
            results.any? {|r| r.error_code == Errors::Code::NOT_CONTROLLER}
          response
        rescue Errors::NotController
          retry if attempts < 2
          raise
        end
      end

      def wait_for_metadata(name)
        clock = @cluster.runtime.clock
        deadline = clock.call + @metadata_wait
        backoff = Retry::Backoff.new(initial: 0.1, maximum: 1.0)
        classify = ->(error, _attempt) {error.is_a?(ConnectionError) || error.is_a?(NoBrokerAvailableError) ? :retry : :raise}
        Retry.until_deadline(deadline, backoff: backoff, classify: classify, clock: clock,
          timeout: ->(last_error) {last_error || Deadline::Exceeded.new("topic #{name.inspect} did not show up in the metadata within #{@metadata_wait}s")}) do
          info = @cluster.refresh_metadata!(topics: [name], force: true).topics[name]
          raise Retry::Again unless yield(info)
        end
      end
    end
  end
end
