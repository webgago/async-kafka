# frozen_string_literal: true

require "async"

require_relative "../../errors"

module Async
  module Kafka
    class Consumer
      module Group
        # What the member knows about the partition counts of its subscribed topics: the counts at the time of the
        # join (the leader's assignment, or a follower's own look), compared later with fresh metadata to notice a
        # topic that gained partitions, and the topic errors that will not go away by waiting.
        class TopicWatch
          # Topic errors that will not go away by waiting: the subscription names a topic the consumer may not read
          # (TOPIC_AUTHORIZATION_FAILED) or that cannot exist (INVALID_TOPIC_EXCEPTION). Like the Java client's poll,
          # each detection raises the error from the next `poll`; the consumer keeps working on its other topics.
          # UNKNOWN_TOPIC_OR_PARTITION stays "missing": the topic may be created later.
          TOPIC_ERRORS = [Codes::TOPIC_AUTHORIZATION_FAILED, Codes::INVALID_TOPIC_EXCEPTION].freeze

          attr_reader :topics

          def initialize(cluster:, fetcher:, group:, logger:)
            @cluster = cluster
            @logger = logger
            @fetcher = fetcher
            @group = group
            clear
          end

          # No counts are known (before the first join, and while the member is not in a generation).
          def clear
            @topics = nil
            @counts = nil
          end

          def known? = !@counts.nil?

          # The leader computed these counts for its assignment.
          def remember(topics, counts)
            @topics = topics
            @counts = counts
          end

          # A follower notes what it sees for its own topics: the cached metadata of these is good when none is older
          # than the cluster's metadata_min_age.
          def record(topics)
            @topics = topics
            begin
              @cluster.metadata_tracker.ensure_fresh(topics, max_age: @cluster.metadata_min_age, until_failure: true)
            # Not `rescue Error` + transient?: any broker or transport failure, retriable or not, is only logged.
            rescue ConnectionError, NoBrokerAvailableError, KafkaError, ClosedError => e
              @logger.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
            end
            report_errors(topics)
            @counts = counts(topics)
          end

          # Refreshes the metadata of the remembered topics (one attempt, through the cluster's tracker: it shares the
          # request with whoever else needs these topics) and says whether their partition counts changed. A failed
          # refresh only skips the check.
          def changed?
            begin
              tracker = @cluster.metadata_tracker
              return false unless tracker.wait(tracker.stale!(@topics), until_failure: true)
            # Not `rescue Error` + transient?: any broker or transport failure, retriable or not, only skips this check.
            rescue ConnectionError, NoBrokerAvailableError, KafkaError, ClosedError => e
              @logger.debug(self, "metadata refresh for group #{@group.group_id.inspect} failed: #{e.message}")
              return false
            end
            report_errors(@topics)
            counts(@topics) != @counts
          end

          def report_errors(topics)
            snapshot = @cluster.cached_metadata or return
            topics.each do |topic|
              info = snapshot.topics[topic]
              next unless info && TOPIC_ERRORS.include?(info.error_code)
              @fetcher.report_error(Errors.exception_for(info.error_code,
                "group #{@group.group_id.inspect}: subscribed topic #{topic.inspect}"))
            end
          end

          # {topic => partition count} for the topics that exist in the cached metadata.
          def counts(topics)
            snapshot = @cluster.cached_metadata
            topics.each_with_object({}) do |topic, acc|
              info = snapshot&.topics&.[](topic)
              acc[topic] = info.partitions.size if info && info.error_code.zero? && !info.partitions.empty?
            end
          end
        end
      end
    end
  end
end
