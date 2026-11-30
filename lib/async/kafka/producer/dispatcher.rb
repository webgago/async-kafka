# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "sender"
require_relative "../wakeup"

module Async
  module Kafka
    class Producer
      # The producer's scheduler: one fiber (a child of `parent`) that, whenever it is woken or a deadline
      # passes, assigns leaders to waiting batches, expires batches past their delivery_timeout, asks for
      # metadata for batches without a leader, starts the producer id acquisition and one Sender fiber per
      # leader, and tells the senders to look again. Also the place where metadata rounds of the cluster's
      # tracker are turned into failures of batches that wait for a topic that cannot be fetched.
      class Dispatcher
        # config::       Producer::Config
        # cluster::      its cached metadata is the source of leaders
        # tracker::      the cluster's MetadataTracker
        # accumulator::  the buffer
        # idempotence::  Idempotence, already bound
        # owner::        the producer (owner of the connections the senders open)
        # fatal::        -> the producer's fatal error or nil (the loop ends when it is set)
        # on_fatal::     ->(error)
        # on_stop::      -> the fiber ended without close or a fatal error (the reactor ended): the producer is
        #                dead, refuse new records
        # on_idle::      ->(now) housekeeping, called every metadata_max_idle / 4 seconds while it says there is
        #                something left to age out: forget what has been idle for metadata_max_idle; returns whether
        #                anything remains
        # transaction::  the Transaction of a transactional producer, or nil
        def initialize(config:, cluster:, tracker:, accumulator:, idempotence:, owner:, fatal:, on_fatal:, on_stop:,
          on_idle: ->(_now) {false}, transaction: nil)
          @transaction = transaction
          @config = config
          @cluster = cluster
          @tracker = tracker
          @accumulator = accumulator
          @idempotence = idempotence
          @owner = owner
          @fatal = fatal
          @on_fatal = on_fatal
          @on_stop = on_stop
          @on_idle = on_idle
          @idle_check_at = nil
          @wakeup = Wakeup.new
          @senders = {}
          @snapshot = nil
          @leaderless_attempts = 0
          @leaderless_refresh_at = 0
        end

        def start(parent)
          @root = parent.async(transient: true, annotation: "kafka producer") {run}
          @tracker_round = @tracker.subscribe {|topics, error| metadata_round(topics, error)}
          self
        end

        def wake = @wakeup.set

        # Called by Producer#close: unsubscribes from the tracker and stops the fibers (senders are its children).
        def stop
          @tracker.unsubscribe(@tracker_round) if @tracker_round
          @root.stop
        end

        # The metadata of `topics` is out of date (a request to them failed). A failure of a request sent
        # before a refresh that covered the topic began is covered by that refresh; see MetadataTracker#stale!.
        def stale_metadata(topics, sent_at: nil)
          @tracker.stale!(topics, sent_at: sent_at)
        rescue ClosedError
          nil # the cluster was closed under us: nothing to refresh
        end

        def leader_of(topic, partition)
          info = @cluster.cached_metadata&.topics&.[](topic) or return nil
          found = info.partition(partition) or return nil
          found.leader? ? found.leader : nil
        end

        def sender_context
          @sender_context ||= Sender::Context.new(config: @config, accumulator: @accumulator,
            idempotence: @idempotence, cluster: @cluster, owner: @owner, on_refresh: method(:stale_metadata),
            on_fatal: @on_fatal, wake: method(:wake), timeout_error: method(:delivery_timeout_error),
            transaction: @transaction)
        end

        private

        def run
          until @fatal.call
            deadline = schedule
            @wakeup.wait(deadline && deadline - @config.clock.call)
          end
        rescue StandardError => e
          @on_fatal.call(e)
        ensure
          @senders.each_value(&:stop)
          @accumulator.fail_all(@fatal.call || ProducerClosedError.new("the producer was stopped before the record was delivered"))
          @on_stop.call
        end

        def schedule
          now = @config.clock.call
          refresh_leaders
          @accumulator.release_held(@tracker.completed_epoch) # after routing: a released batch goes to the new leader
          expire_batches(now)
          deadline = refresh_leaderless(now)
          @idempotence.start(@root)
          @transaction&.start(@root)
          ensure_senders
          retire_senders
          @senders.each_value(&:wake)
          [@accumulator.next_deadline(now), deadline, idle_check(now)].compact.min
        end

        # Runs the idle housekeeping when it is due and returns when it is due next (nil: nothing to age out, the
        # next produce wakes the dispatcher and arms it again).
        def idle_check(now)
          if @idle_check_at && now >= @idle_check_at
            @idle_check_at = nil
            return nil unless @on_idle.call(now)
          end
          @idle_check_at ||= now + @config.metadata_max_idle / 4.0
        end

        def refresh_leaders
          snapshot = @cluster.cached_metadata
          return if snapshot.nil? || snapshot.equal?(@snapshot)
          @snapshot = snapshot
          @accumulator.assign_leaders
        end

        def ensure_senders
          @accumulator.leaders.each do |node_id|
            @senders[node_id] ||= Sender.new(sender_context, node_id).start(@root)
          end
        end

        # Stops the senders of brokers that lead no partition any more (the cluster replaced them) once their last
        # request is answered; a request that ends wakes the dispatcher, so this is reached again.
        def retire_senders
          leaders = @accumulator.leaders
          @senders.delete_if do |node_id, sender|
            next false if leaders.include?(node_id) || !sender.idle?
            sender.stop
            true
          end
        end

        def expire_batches(now)
          @accumulator.expire(now) do |batch|
            error = delivery_timeout_error(batch)
            @idempotence.reset!(error) if batch.sequenced? # it may have reached the broker: its sequence is unclear
            @accumulator.settle_batch(batch, error: error)
          end
        end

        # The error for a batch that used up its delivery_timeout.
        def delivery_timeout_error(batch)
          last = batch.last_error
          message = "delivery timeout of #{@config.delivery_timeout}s exceeded for #{batch} (#{batch.size} records, " \
            "#{batch.attempts} retries)"
          message += "; last error: #{last.class}: #{last.message}" if last
          message += "; no leader is known for the partition" if last.nil? && leader_of(batch.topic, batch.partition).nil?
          DeliveryTimeoutError.new(message, last_error: last)
        end

        # Asks the tracker to refresh the topics that have batches waiting for a leader, paced with backoff. Returns the
        # time the dispatcher should look again (nil when nothing is leaderless).
        def refresh_leaderless(now)
          leaderless = @accumulator.leaderless_topics
          if leaderless.empty?
            @leaderless_attempts = 0
            return nil
          end
          if now >= @leaderless_refresh_at
            stale_metadata(leaderless)
            @leaderless_attempts += 1
            @leaderless_refresh_at = now + @config.backoff.delay(@leaderless_attempts)
          end
          @leaderless_refresh_at
        end

        # Called by the tracker after every round of the cluster. Errors a later round may get past are left to the
        # tracker's retries; the rest (authentication, TLS, authorization) would only repeat, so batches that wait for a
        # leader fail with them.
        def metadata_round(topics, error)
          if error
            # Batches held for this round are retried (and ask again) instead of waiting for a later one.
            @accumulator.release_held(@tracker.completed_epoch, topics)
            fail_leaderless(topics, error) unless transient?(error)
          else
            fail_topics_with_errors(@cluster.cached_metadata, topics)
          end
          wake
        end

        # Errors a later refresh may get past: broker trouble and anything marked retriable.
        def transient?(error)
          error.is_a?(Error) && error.transient?
        end

        # A refresh that succeeded can still say that a topic is not usable: its batches that wait for a leader fail
        # with that error (TOPIC_AUTHORIZATION_FAILED, INVALID_TOPIC_EXCEPTION, ...) instead of timing out. Retriable
        # codes (UNKNOWN_TOPIC_OR_PARTITION, LEADER_NOT_AVAILABLE) keep waiting for the topic to appear.
        def fail_topics_with_errors(snapshot, topics)
          topics.each do |topic|
            code = snapshot.topics[topic]&.error_code
            next if code.nil? || code.zero? || Errors.for_code(code).retriable?
            fail_leaderless([topic], Errors.exception_for(code, "metadata for topic #{topic.inspect}"))
          end
        end

        # Batches that wait for a leader whose metadata cannot be fetched fail with the reason instead of
        # timing out as "no leader is known".
        def fail_leaderless(topics, error)
          @accumulator.expire_leaderless(topics) do |batch|
            @idempotence.reset!(error) if batch.sequenced?
            @accumulator.settle_batch(batch, error: error)
          end
          wake
        end
      end
    end
  end
end
