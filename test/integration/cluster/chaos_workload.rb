# frozen_string_literal: true

# The traffic of the chaos cluster tests (chaos_*.rb): an idempotent acks=all producer writing at a steady rate to the
# partitions of a topic and a consumer group of two members reading them, both kept alive for the whole scenario. It
# records what was acknowledged and what was delivered and, in `finish`, checks the two against each other. Used in
# process by the chaos tests and, for the broker-on-a-new-IP test, inside a container by chaos_client.rb, so it
# depends on nothing but the gem (the verdicts are asserted by the callers, see chaos_support.rb).
# Inert unless KAFKA_CLUSTER is set.
require "async"
require "async/kafka"
require "set"

if ENV["KAFKA_CLUSTER"]
  # What the workload's clients log (Console's interface: warn(subject, *message)).
  class ClChaosLog
    attr_reader :lines

    def initialize = @lines = []

    %i[debug info warn error fatal].each do |level|
      define_method(level) do |*args, **_, &block|
        @lines << [level, args.map(&:to_s).join(" ")]
        block&.call
      end
    end
  end

  # What a process holds: threads, live fibers, open sockets and file descriptors, after a GC.
  module ClResources
    def self.sample
      2.times {GC.start}
      {
        "threads" => Thread.list.size,
        "fibers" => ObjectSpace.each_object(Fiber).count(&:alive?),
        "sockets" => ObjectSpace.each_object(BasicSocket).count {|socket| !socket.closed?},
        "fds" => (Dir.children("/dev/fd").size rescue 0)
      }
    end
  end

  class ClChaosWorkload
    Rec = Struct.new(:value, :partition, :seq, :produced_at, :handle, :acked_at)

    BATCH = 100 # max_records of a poll; a rebalance can redeliver at most the batch that was not committed yet

    def self.clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    # bootstrap:: the brokers to dial; rate:: about how many records per second (spread over the partitions, each
    # record to an explicit partition so that the expected order per partition is known); producer_options and
    # consumer_options override the defaults; socket_factory is given to every client.
    def initialize(topic:, bootstrap:, group_protocol: :classic, rate: 200, partitions: 3, group_id: nil, producer_options: {},
      consumer_options: {}, socket_factory: nil, members: 2)
      @topic = topic
      @bootstrap = bootstrap
      @group_protocol = group_protocol
      @group_id = group_id || "#{topic}-group"
      @pause_between = 1.0 / rate
      @partitions = partitions
      @members = members
      @producer_options = producer_options
      @consumer_options = consumer_options
      @net = socket_factory ? {socket_factory: socket_factory} : {}
      @log = ClChaosLog.new
      @recs = []
      @acked = 0
      @failed = 0
      @deliveries = [] # [time, member, partition, offset, value] in the order the application got them
      @first_times = []
      @seen = Set.new
      @events = []
      @consumer_errors = []
      @produce_errors = []
      @commit_errors = 0
      @resources = {}
      @stop_producing = false
      @stop_consuming = false
      @tasks = []
    end

    attr_reader :log, :acked, :failed

    def delivered_unique = @seen.size

    # Counters the tests compare before and after a disturbance.
    def rebalance_events = @events.size

    def consumer_error_count = @consumer_errors.size

    def produce_error_count = @produce_errors.size

    def warning_count = @log.lines.count {|level, _| level == :warn}

    def produced = @recs.size

    def clock = self.class.clock

    # Takes the baseline (before anything is created), creates the clients and starts the loops. Inside a reactor.
    def start
      @root = Async::Task.current
      @t0 = clock
      @resources["baseline"] = ClResources.sample
      @producer = Async::Kafka::Producer.new(bootstrap_servers: @bootstrap, acks: :all, idempotent: true, linger: 0.005,
        delivery_timeout: 120, request_timeout: 8, retry_backoff_max: 1.0, metadata_wait: 90, logger: @log, **@net,
        **@producer_options)
      @tasks << @root.async(annotation: "chaos producer") {produce_loop}
      @members.times {|member| @tasks << @root.async(annotation: "chaos consumer #{member}") {consume_loop(member)}}
      self
    end

    def sample(name) = @resources[name.to_s] = ClResources.sample

    # Polls the block until it is true; raises with the state of the run when `seconds` pass.
    def wait_until(seconds, what)
      deadline = clock + seconds
      until yield
        raise "timed out after #{seconds}s waiting for #{what} (#{state})" if clock > deadline
        sleep 0.1
      end
    end

    # Waits for `count` more records to be acknowledged and delivered than there are now: the clients are working again.
    def wait_progress(count, seconds: 120)
      acked = @acked
      delivered = delivered_unique
      wait_until(seconds, "#{count} more records acknowledged and delivered") do
        @acked >= acked + count && delivered_unique >= delivered + count
      end
    end

    def state = "produced #{produced}, acked #{@acked}, failed #{@failed}, delivered #{delivered_unique}, consumer errors #{@consumer_errors.size}"

    # Stops the producer, waits for every handle to settle and every acknowledged record to be delivered, closes the
    # clients and returns the analysis (a Hash with String keys, JSON-able).
    def finish(settle: 150, drain: 90)
      @stop_producing = true
      @tasks.first.wait
      deadline = clock + settle
      @recs.each {|rec| rec.handle.wait_settled([deadline - clock, 0].max)}
      @producer.close
      sleep 0.2 # the callbacks of the last handles run in fibers of their own
      acked_values = @recs.select {|rec| rec.handle.succeeded?}.to_set(&:value)
      drain_deadline = clock + drain
      sleep 0.1 until clock > drain_deadline || acked_values.all? {|value| delivered?(value)}
      shutdown
      @resources["closed"] = ClResources.sample
      analyze
    end

    # Stops the loops and closes the clients; idempotent.
    def shutdown
      @stop_producing = @stop_consuming = true
      @tasks.each(&:wait)
      @tasks.clear
    end

    private

    def delivered?(value)
      @delivered_index ||= {}
      @delivered_scanned ||= 0
      while @delivered_scanned < @deliveries.size
        @delivered_index[@deliveries[@delivered_scanned][4]] = true
        @delivered_scanned += 1
      end
      @delivered_index.key?(value)
    end

    def produce_loop
      i = 0
      until @stop_producing
        begin
          send_record(i)
        rescue Async::Kafka::ProducerClosedError
          break
        rescue Async::Kafka::Error => e
          @produce_errors << "#{e.class}: #{e.message}"
          sleep 0.2
          next
        end
        i += 1
        sleep @pause_between
      end
    end

    # A method of its own: the delivery callback must close over this record, not over a loop variable.
    def send_record(i)
      partition = i % @partitions
      seq = i / @partitions
      value = "#{partition}:#{seq}"
      rec = Rec.new(value, partition, seq, clock)
      rec.handle = @producer.produce(@topic, value, partition: partition) do |handle|
        if handle.succeeded?
          rec.acked_at = clock
          @acked += 1
        else
          @failed += 1
        end
      end
      @recs << rec
    end

    def consume_loop(member)
      options = {session_timeout: 6, heartbeat_interval: 1, rebalance_timeout: 30, request_timeout: 8, fetch_max_wait: 0.5,
        metadata_wait: 90, retry_backoff_max: 1.0}
      consumer = Async::Kafka::Consumer.new(bootstrap_servers: @bootstrap, group_id: @group_id, group_protocol: @group_protocol,
        enable_auto_commit: false, auto_offset_reset: :earliest, logger: @log, **@net, **options, **@consumer_options)
      # The revocation of `close` is not a rebalance: it comes after the last delivery and must not excuse a duplicate.
      event = ->(kind) {->(tps) {@events << [clock, member, kind, tps.size] unless @stop_consuming}}
      consumer.subscribe([@topic], on_assigned: event.(:assigned), on_revoked: event.(:revoked), on_lost: event.(:lost))
      until @stop_consuming
        records = begin
          consumer.poll(timeout: 0.5, max_records: BATCH)
        rescue Async::Kafka::ConsumerClosedError
          raise
        rescue Async::Kafka::Error => e
          @consumer_errors << "#{e.class}: #{e.message}"
          sleep 0.2
          next
        end
        next if records.empty?
        now = clock
        records.each do |record|
          @deliveries << [now, member, record.partition, record.offset, record.value]
          @first_times << now if @seen.add?([record.partition, record.offset])
        end
        begin
          consumer.commit
        rescue Async::Kafka::Error => e
          @commit_errors += 1
          @log.debug(self, "commit failed: #{e.class}: #{e.message}")
        end
      end
    ensure
      begin
        consumer&.close
      rescue Async::Kafka::Error => e
        @log.debug(self, "close failed: #{e.class}: #{e.message}")
      end
    end

    def analyze
      by_value = @recs.to_h {|rec| [rec.value, rec]}
      acked = @recs.select {|rec| rec.handle&.succeeded?}
      failed = @recs.select {|rec| rec.handle&.failed?}
      hung = @recs.reject {|rec| rec.handle&.done?}
      # The log as the application saw it, per partition: (offset => value), gaps, redeliveries.
      log = Hash.new {|h, k| h[k] = {}}
      max_offset = Hash.new(-1)
      gaps = []
      conflicts = []
      redelivered = 0
      unexplained = 0 # redeliveries before the first time a member gave up or lost a partition
      first_gone = @events.find {|_, _, kind, size| size.positive? && %i[revoked lost].include?(kind)}&.first
      @deliveries.each do |at, _, partition, offset, value|
        if offset > max_offset[partition] + 1
          gaps << "#{@topic}-#{partition}: offset #{offset} after #{max_offset[partition]}"
        end
        if log[partition].key?(offset)
          redelivered += 1
          unexplained += 1 if first_gone.nil? || at < first_gone
          conflicts << "#{partition}@#{offset}: #{log[partition][offset]} then #{value}" if log[partition][offset] != value
        end
        log[partition][offset] = value
        max_offset[partition] = offset if offset > max_offset[partition]
      end
      delivered_values = log.values.flat_map(&:values)
      offsets_of = Hash.new {|h, k| h[k] = []}
      log.each {|partition, entries| entries.each {|offset, value| offsets_of[value] << [partition, offset]}}
      lost = acked.reject {|rec| offsets_of.key?(rec.value)}.map(&:value)
      unknown = delivered_values.reject {|value| by_value.key?(value)}
      twice = offsets_of.select {|_, where| where.size > 1}.keys
      wrong_place = acked.select do |rec|
        report = rec.handle.report
        where = offsets_of[rec.value].first
        where && (where[0] != report.partition || (report.offset >= 0 && where[1] != report.offset))
      end.map(&:value)
      unacked = delivered_values.select {|value| (rec = by_value[value]) && !rec.handle&.succeeded?}
      disordered = log.filter_map do |partition, entries|
        seqs = entries.sort.map {|_, value| by_value[value]&.seq}
        "#{@topic}-#{partition}" unless seqs.each_cons(2).all? {|a, b| a && b && a < b}
      end
      gap = @first_times.each_cons(2).map {|a, b| b - a}.max || 0.0
      gone = @events.select {|_, _, kind, size| size.positive? && %i[revoked lost].include?(kind)}.size
      {
        "produced" => @recs.size,
        "acked" => acked.size,
        "failed" => failed.map {|rec| rec.handle.error.class.name}.tally,
        "failed_messages" => failed.map {|rec| rec.handle.error.message}.uniq.first(5),
        "hung" => hung.size,
        "delivered" => @deliveries.size,
        "delivered_unique" => delivered_values.size,
        "redelivered" => redelivered,
        "redelivery_allowance" => gone * BATCH,
        "unexplained_redelivered" => unexplained,
        "gaps" => gaps.first(10),
        "conflicts" => conflicts.first(10),
        "lost" => lost.first(10),
        "lost_count" => lost.size,
        "unknown" => unknown.first(10),
        "twice_in_log" => twice.first(10),
        "wrong_place" => wrong_place.first(10),
        "unacked_delivered" => unacked.size,
        "disordered" => disordered,
        "max_ack_latency" => acked.map {|rec| (rec.acked_at || clock) - rec.produced_at}.max.to_f.round(2),
        "max_consume_gap" => gap.round(2),
        "slowest_acks" => acked.sort_by {|rec| -((rec.acked_at || clock) - rec.produced_at)}.first(3).map do |rec|
          "#{rec.value} produced at +#{(rec.produced_at - @t0).round(1)}s took #{((rec.acked_at || clock) - rec.produced_at).round(1)}s" \
            "#{" (callback did not run)" unless rec.acked_at}"
        end,
        "rebalances" => @events.group_by {|_, _, kind, _| kind.to_s}.transform_values(&:size),
        "consumer_errors" => @consumer_errors.tally.first(10).to_h,
        "consumer_error_count" => @consumer_errors.size,
        "produce_errors" => @produce_errors.tally.first(10).to_h,
        "commit_errors" => @commit_errors,
        "warnings" => @log.lines.count {|level, _| level == :warn},
        "warning_sample" => @log.lines.select {|level, _| level == :warn}.map(&:last).uniq.first(5),
        "errors_logged" => @log.lines.count {|level, _| %i[error fatal].include?(level)},
        "resources" => @resources
      }
    end
  end
end
