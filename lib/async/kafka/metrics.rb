# frozen_string_literal: true

require_relative "instrumentation"

module Async
  module Kafka
    # An opt-in subscriber for the `instrumentation:` option that keeps counters, gauges and histograms per event, in
    # memory, and hands them out as a plain Hash for an exporter you write (Prometheus, StatsD, a log line).
    #
    #   metrics = Async::Kafka::Metrics.new
    #   producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092", instrumentation: metrics)
    #   ...
    #   metrics.snapshot["request.async_kafka"]
    #   # => [{labels: {api: "Produce"}, count: 120, errors: 0, counters: {bytes_in: 4_200, bytes_out: 91_000},
    #   #      gauges: {}, histograms: {duration: {count: 120, sum: 1.9, min: 0.004, max: 0.09, mean: 0.0158,
    #   #                                          p50: 0.012, p99: 0.07}}}]
    #
    # Every event has one series per combination of the label payload keys its spec names (`api` for a request,
    # `topic` for a batch, ...); the default spec keeps labels low-cardinality on purpose (no partition, no node).
    # A series has
    #
    # * `count`: events seen, `errors`: those whose payload had an `:error`;
    # * `counters`: sums of numeric payload keys (records, bytes, ...);
    # * `gauges`: the last value of numeric payload keys (queue depth, lag, ...);
    # * `histograms`: for numeric payload keys (durations, sizes): `count`, `sum`, `min`, `max`, `mean` and the
    #   quantiles `p50` and `p99`, estimated from a fixed-size random sample (a reservoir) of the observations,
    #   so memory stays bounded; the other fields are exact.
    #
    # `Metrics.new(spec: {event => {labels: [...], counters: [...], gauges: [...], histograms: [...]}})` replaces the
    # spec of the named events (an event with no spec is only counted). `call` never yields to the reactor and holds
    # a Mutex while it updates, so one Metrics may be shared by clients in several fibers or threads, and
    # `snapshot` may be taken from another thread (an exporter's).
    class Metrics
      E = Instrumentation::Events
      Spec = Data.define(:labels, :counters, :gauges, :histograms)

      DEFAULT_SPEC = {
        E::REQUEST => {labels: [:api], counters: [:bytes_in, :bytes_out], histograms: [:duration]},
        E::CONNECTION_CONNECT => {histograms: [:duration]},
        E::CONNECTION_AUTH => {labels: [:mechanism], histograms: [:duration]},
        E::CONNECTION_DISCONNECT => {histograms: [:duration]},
        E::PRODUCER_BATCH_SENT => {labels: [:topic], counters: [:records, :bytes, :uncompressed_bytes],
                                   histograms: [:duration, :compression_ratio, :records]},
        E::PRODUCER_DELIVERY => {labels: [:topic], counters: [:succeeded, :failed]},
        E::PRODUCER_RETRY => {labels: [:reason], histograms: [:backoff]},
        E::PRODUCER_BUFFER_WAIT => {histograms: [:wait], gauges: [:buffered_records, :buffered_bytes]},
        E::CONSUMER_FETCH => {counters: [:records, :bytes], histograms: [:latency, :records]},
        E::CONSUMER_POLL => {counters: [:records], histograms: [:duration]},
        E::CONSUMER_COMMIT => {counters: [:partitions], histograms: [:duration]},
        E::CONSUMER_REBALANCE => {labels: [:phase], counters: [:revoked, :assigned], gauges: [:generation],
                                  histograms: [:duration]},
        E::CONSUMER_LAG => {gauges: [:total]},
        E::PROCESSOR_HANDLER => {labels: [:outcome], histograms: [:duration]},
        E::PROCESSOR_QUEUE => {gauges: [:queued, :in_flight]}
      }.freeze

      # Observations kept per histogram for the quantiles.
      RESERVOIR_SIZE = 256

      # count, sum, min, max exactly; a reservoir sample (Algorithm R) for the quantiles.
      class Histogram
        def initialize(size, random)
          @size = size
          @random = random
          @count = 0
          @sum = 0
          @min = nil
          @max = nil
          @sample = []
        end

        def observe(value)
          @count += 1
          @sum += value
          @min = value if @min.nil? || value < @min
          @max = value if @max.nil? || value > @max
          if @sample.size < @size
            @sample << value
          else
            slot = @random.rand(@count)
            @sample[slot] = value if slot < @size
          end
        end

        def to_h
          sorted = @sample.sort
          {count: @count, sum: @sum, min: @min, max: @max, mean: @sum.fdiv(@count), p50: quantile(sorted, 0.5),
           p99: quantile(sorted, 0.99)}
        end

        private

        def quantile(sorted, fraction) = sorted[((sorted.size - 1) * fraction).ceil]
      end
      private_constant :Histogram

      Series = Struct.new(:labels, :count, :errors, :counters, :gauges, :histograms)
      private_constant :Series

      # `spec:` changes the spec of events (see above); `reservoir_size:` and `random:` tune the quantile sample.
      def initialize(spec: {}, reservoir_size: RESERVOIR_SIZE, random: Random.new)
        @specs = DEFAULT_SPEC.merge(spec).transform_values do |entry|
          Spec.new(labels: Array(entry[:labels]).freeze, counters: Array(entry[:counters]).freeze,
            gauges: Array(entry[:gauges]).freeze, histograms: Array(entry[:histograms]).freeze)
        end.freeze
        @reservoir_size = reservoir_size
        @random = random
        @mutex = Mutex.new
        @events = {}
      end

      NO_SPEC = Spec.new(labels: [].freeze, counters: [].freeze, gauges: [].freeze, histograms: [].freeze)
      private_constant :NO_SPEC

      # The instrumentation entry point: records one event.
      def call(event, payload)
        spec = @specs.fetch(event, NO_SPEC)
        @mutex.synchronize do
          series = series_for(event, spec, payload)
          series.count += 1
          series.errors += 1 if payload[:error]
          spec.counters.each do |key|
            value = payload[key]
            series.counters[key] = series.counters.fetch(key, 0) + value if value.is_a?(Numeric)
          end
          spec.gauges.each do |key|
            value = payload[key]
            series.gauges[key] = value if value.is_a?(Numeric)
          end
          spec.histograms.each do |key|
            value = payload[key]
            next unless value.is_a?(Numeric)
            (series.histograms[key] ||= Histogram.new(@reservoir_size, @random)).observe(value)
          end
        end
        nil
      end

      # A plain Hash, safe to keep and to hand to another thread: {event => [series, ...]}, a series being
      # {labels:, count:, errors:, counters:, gauges:, histograms:} (see the class comment). Events never seen are absent.
      def snapshot
        @mutex.synchronize do
          @events.transform_values do |by_labels|
            by_labels.each_value.map do |series|
              {labels: series.labels.dup, count: series.count, errors: series.errors, counters: series.counters.dup,
               gauges: series.gauges.dup, histograms: series.histograms.transform_values(&:to_h)}
            end
          end
        end
      end

      # Forgets everything recorded so far.
      def reset!
        @mutex.synchronize {@events.clear}
        self
      end

      private

      def series_for(event, spec, payload)
        by_labels = (@events[event] ||= {})
        key = spec.labels.empty? ? spec.labels : spec.labels.map {|label| payload[label]}
        by_labels[key] ||= Series.new(spec.labels.zip(key).to_h, 0, 0, {}, {}, {})
      end
    end
  end
end
