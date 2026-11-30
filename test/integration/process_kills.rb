# frozen_string_literal: true

# What happens to the clients' guarantees when the PROCESS around them dies or is signalled: SIGKILL of idempotent and
# transactional producers (also in the middle of a transaction and of a commit), of a consume-transform-produce loop,
# SIGTERM / SIGINT of plain producer and consumer applications (with and without a signal handler) and of a Processor.
# Every scenario runs the client in a child Ruby process (Process.spawn, like the crash test of processing.rb), the
# child reports what it did to a log file after each step (one line per event, written with sync), and the parent
# compares that log with what is really in the topic and in the group. Inert unless KAFKA_BOOTSTRAP is set (see
# broker.rb). It needs no Docker container (topics and groups go through the Admin API); the group tests use session
# timeouts of 6 s and more, which every default broker accepts.
#
# The coordinator-kill scenarios (docker kill of the group coordinator during a rebalance and during a commit) need
# three brokers and live in cluster/group_coordinator_kill.rb.
require "json"
require "rbconfig"
require "tempfile"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  PK_LIB = File.expand_path("../../lib", __dir__) unless defined?(PK_LIB)
  PK_TP = Async::Kafka::TopicPartition unless defined?(PK_TP)

  def pk_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  def pk_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  # Polls the block (bounded) until it returns something truthy; returns that, or the last falsy value on timeout.
  def pk_until(seconds = 30)
    deadline = pk_clock + seconds
    until (result = yield)
      return result if pk_clock > deadline
      sleep 0.05
    end
    result
  end

  def pk_topic(prefix, partitions)
    name = pk_unique(prefix)
    Sync {IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) {|admin| admin.create_topic(name, partitions: partitions)}}
    name
  end

  # Every record of the topic (or of its partitions up to the end offsets of the isolation level) as
  # [partition, offset, value, key] rows, read with a consumer of its own. Call inside a reactor.
  def pk_read(topic, partitions, isolation: :read_uncommitted, timeout: 60)
    consumer = IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, auto_offset_reset: :earliest, isolation_level: isolation)
    begin
      tps = partitions.times.map {|p| PK_TP[topic, p]}
      consumer.assign(tps)
      ends = consumer.end_offsets(tps)
      rows = []
      deadline = pk_clock + timeout
      until tps.all? {|tp| consumer.position(tp) >= ends[tp]} || pk_clock > deadline
        consumer.poll(timeout: 0.5).each {|r| rows << [r.partition, r.offset, r.value, r.key]}
      end
      rows
    ensure
      consumer.close
    end
  end

  # {TopicPartition => committed offset} of a group, through the Admin API.
  def pk_committed(group)
    Sync {IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) {|admin| admin.list_group_offsets(group).transform_values(&:offset)}}
  end

  def pk_members(group)
    Sync do
      IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
        admin.describe_group(group).members
      rescue IT::Errors::GroupIdNotFound
        []
      end
    end
  end

  # Produces `count` records "in-<i>" (key "k<i>", partition i % partitions) and waits for the acknowledgements.
  def pk_produce_inputs(topic, count, partitions)
    Sync do
      producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
      handles = count.times.map {|i| producer.produce(topic, "in-#{i}", key: "k#{i}", partition: i % partitions)}
      producer.flush
      handles.each {|h| h.wait(timeout: 60)}
      producer.close
    end
    count
  end

  # Shared by every child script: the event log (one line per event, sync), the options the parent passed, helpers.
  PK_PRELUDE = <<~'RUBY' unless defined?(PK_PRELUDE)
    require "async"
    require "async/kafka"
    require "json"
    $log = File.open(ENV.fetch("PK_LOG"), "a")
    $log.sync = true
    def note(*parts) = $log.puts(parts.join(" "))
    OPTS = JSON.parse(ENV.fetch("PK_OPTS", "{}"), symbolize_names: true)
    BOOT = ENV.fetch("KAFKA_BOOTSTRAP")
    TOPIC = ENV["PK_TOPIC"]
    def mono = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  RUBY

  # A child Ruby process running PK_PRELUDE + `body`. Its events are in `lines`; its stderr in `stderr`.
  class PkChild
    attr_reader :pid

    def initialize(body, env: {}, opts: {})
      @script = Tempfile.new(["pk-child", ".rb"])
      @script.write(PK_PRELUDE + body)
      @script.close
      @log = Tempfile.new(["pk-child", ".log"])
      @log.close
      @err = Tempfile.new(["pk-child", ".err"])
      @err.close
      environment = {"KAFKA_BOOTSTRAP" => IT_BOOTSTRAP, "PK_LOG" => @log.path, "PK_OPTS" => JSON.generate(opts)}.merge(env)
      @pid = Process.spawn(environment, RbConfig.ruby, "-I", PK_LIB, @script.path, out: File::NULL, err: @err.path)
      @status = nil
    end

    # [[tag, arg, ...], ...] in the order written.
    def lines = File.readlines(@log.path, chomp: true).map(&:split)

    def with(tag) = lines.select {|line| line.first == tag}

    def count(tag) = with(tag).size

    def stderr = File.read(@err.path)

    def signal(name)
      Process.kill(name, @pid)
    rescue Errno::ESRCH
      nil
    end

    # The Process::Status once the child ended (waiting at most `timeout` seconds), else nil.
def status(timeout = 0)
  return @status if @status
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
  loop do
    done, status = Process.wait2(@pid, Process::WNOHANG)
    return @status = status if done
    return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    sleep 0.05
  rescue Errno::ECHILD
    return @status = nil
  end
end

    def kill!
      signal(:KILL)
      status(10)
    end

    def cleanup
      kill!
    ensure
      [@script, @log, @err].each(&:unlink)
    end
  end

  # Yields a spawner `spawn.call(body, env:, opts:)`; whatever it started is killed and cleaned up afterwards, so no test
  # leaves an orphan, however it ends.
  def pk_children
    children = []
    yield ->(body, **options) {PkChild.new(body, **options).tap {|child| children << child}}
  ensure
    children&.each(&:cleanup)
  end

  # ---------------------------------------------------------------------------------------------------------------
  # Child scripts

  # Produces "v<n>" to partition n % partitions for the numbers of OPTS (`from`/`to`, or the list `numbers`) with an
  # idempotent acks=all producer, as fast as it can; logs "P n" when produce accepted a record and "ACK n partition
  # offset" from its delivery callback.
  PK_IDEMPOTENT_SCRIPT = <<~'RUBY' unless defined?(PK_IDEMPOTENT_SCRIPT)
    Sync do
      producer = Async::Kafka::Producer.new(bootstrap_servers: BOOT, acks: :all, linger: 0.002)
      numbers = OPTS[:numbers] || (OPTS[:from]...OPTS[:to]).to_a
      numbers.each_with_index do |n, i|
        producer.produce(TOPIC, "v#{n}", partition: n % OPTS[:partitions]) do |handle|
          note(handle.succeeded? ? "ACK" : "FAIL", n, handle.report&.partition, handle.report&.offset)
        end
        note "P", n
        sleep 0.001 if i % 50 == 49
      end
      producer.close
      note "DONE"
    end
  RUBY

  # Transactions of 10 records "t<i>-<j>" (partition j % partitions) for i in OPTS[:first]..OPTS[:last], committed one
  # after the other. Logs INIT after init_transactions, "OPEN i" when the records of transaction i are flushed (in the
  # log, not committed), "COMMITTING i" before and "COMMITTED i" after commit_transaction. OPTS[:open_at] = i holds the
  # transaction open there (until the file OPTS[:go] exists, when that is set; a commit that finds the producer fenced
  # logs "FENCED <class>").
  PK_TXN_SCRIPT = <<~'RUBY' unless defined?(PK_TXN_SCRIPT)
    Sync do
      producer = Async::Kafka::Producer.new(bootstrap_servers: BOOT, transactional_id: ENV.fetch("PK_TID"), linger: 0.002,
        transaction_timeout: 60)
      producer.init_transactions
      note "INIT"
      OPTS[:first].upto(OPTS[:last]) do |i|
        producer.begin_transaction
        10.times {|j| producer.produce(TOPIC, "t#{i}-#{j}", partition: j % OPTS[:partitions])}
        if OPTS[:open_at] == i
          producer.flush
          note "OPEN", i
          if OPTS[:go]
            sleep 0.05 until File.exist?(OPTS[:go])
          else
            sleep
          end
        end
        note "COMMITTING", i
        begin
          producer.commit_transaction
        rescue Async::Kafka::ProducerFencedError => e
          note "FENCED", e.class.name
          exit 0
        end
        note "COMMITTED", i
        sleep OPTS[:pause] if OPTS[:pause]
      end
      producer.close
      note "DONE"
    end
  RUBY

  # Consume-transform-produce: reads TOPIC as a group member, writes "o:<value>" to OPTS[:out] and commits the consumed
  # offsets in the same transaction. Logs "OPEN <records>" when it holds a transaction open (OPTS[:open_at] = the number
  # of transactions to commit first; OPTS[:open_phase] "produced" or "offsets_sent"), "COMMITTED <records>" per
  # transaction. Without open_at it stops by itself after 3 s without records once it owns partitions.
  PK_CTP_SCRIPT = <<~'RUBY' unless defined?(PK_CTP_SCRIPT)
    Sync do
      consumer = Async::Kafka::Consumer.new(bootstrap_servers: BOOT, group_id: ENV.fetch("PK_GROUP"), auto_offset_reset: :earliest,
        enable_auto_commit: false, session_timeout: 6, heartbeat_interval: 1, rebalance_timeout: 20)
      producer = Async::Kafka::Producer.new(bootstrap_servers: BOOT, transactional_id: ENV.fetch("PK_TID"), linger: 0.002,
        transaction_timeout: 60)
      producer.init_transactions
      consumer.subscribe([TOPIC])
      note "INIT"
      committed = 0
      idle_since = nil
      loop do
        records = consumer.poll(timeout: 0.3, max_records: 10)
        if records.empty?
          idle_since = consumer.assignment.empty? ? nil : (idle_since || mono)
          next if idle_since.nil?
          break if !OPTS[:open_at] && mono - idle_since > 3
          next
        end
        idle_since = nil
        producer.begin_transaction
        records.each {|r| producer.produce(OPTS[:out], "o:#{r.value}", key: r.key, partition: r.partition)}
        hold = OPTS[:open_at] == committed
        if hold && OPTS[:open_phase] == "produced"
          producer.flush
          note "OPEN", records.size
          sleep
        end
        offsets = records.group_by(&:partition).to_h {|p, rs| [Async::Kafka::TopicPartition[TOPIC, p], rs.map(&:offset).max + 1]}
        producer.send_offsets_to_transaction(offsets, consumer.group_metadata)
        if hold && OPTS[:open_phase] == "offsets_sent"
          producer.flush
          note "OPEN", records.size
          sleep
        end
        producer.commit_transaction
        committed += 1
        note "COMMITTED", records.size
        sleep OPTS[:pause] if OPTS[:pause]
      end
      producer.close
      consumer.close
      note "DONE"
    end
  RUBY

  # A producer application with a signal handler (OPTS[:handler]): "flag" sets a flag the main loop checks (the plain
  # way), "interrupt" turns the signal into an Interrupt in the main thread (what examples/consume_standalone.rb does)
  # inside Producer.open, whose ensure closes the producer; "none" installs nothing (Ruby's default signal handling,
  # no trap) and uses Producer.open, or, with OPTS[:ensure_close], Producer.new with close in an ensure, or, with
  # OPTS[:no_close], Producer.new without any close. It buffers 200 records
  # (linger 30 s, so none has been sent) and logs "READY"; "ACK n" per delivery, "SIGNAL" in the handler, "CLOSED
  # <seconds>" after close, "EXIT" at the end.
  PK_SIGNAL_PRODUCER_SCRIPT = <<~'RUBY' unless defined?(PK_SIGNAL_PRODUCER_SCRIPT)
    stop = false
    case OPTS[:handler]
    when "flag" then %w[TERM INT].each {|name| trap(name) { note "SIGNAL"; stop = true }}
    when "interrupt" then %w[TERM INT].each {|name| trap(name) { note "SIGNAL"; Thread.main.raise(Interrupt) }}
    end

    def produce_all(producer)
      200.times do |n|
        producer.produce(TOPIC, "v#{n}", partition: n % OPTS[:partitions]) {|handle| note "ACK", n if handle.succeeded?}
        note "P", n
      end
      note "READY"
    end

    def timed_close(producer)
      started = mono
      producer.close(timeout: 10)
      note "CLOSED", mono - started
    end

    begin
      Sync do
        options = {bootstrap_servers: BOOT, acks: :all, linger: 30}
        if OPTS[:handler] == "flag"
          producer = Async::Kafka::Producer.new(**options)
          produce_all(producer)
          sleep 0.05 until stop
          timed_close(producer)
        elsif OPTS[:ensure_close]
          producer = Async::Kafka::Producer.new(**options)
          begin
            produce_all(producer)
            sleep
          ensure
            note "ENSURE"
            timed_close(producer)
          end
        elsif OPTS[:no_close]
          producer = Async::Kafka::Producer.new(**options)
          produce_all(producer)
          sleep
        else
          Async::Kafka::Producer.open(**options) do |producer|
            produce_all(producer)
            begin
              sleep
            rescue Async::Cancel
              raise unless OPTS[:stubborn]
              note "STUBBORN" # an application task that does not stop when asked: only a second signal ends the process
              sleep
            end
          ensure
            note "ENSURE"
          end
          note "NOT REACHED"
        end
      end
    rescue Interrupt
      note "INTERRUPT"
    end
    note "EXIT"
  RUBY

  # A plain Consumer group member: polls, "processes" each record (log "S partition offset" before, "D partition offset"
  # after, 3 ms in between), and on SIGTERM (OPTS[:trap] true) finishes the batch it holds, then close (which commits
  # the delivered positions: auto-commit is on but its interval is 60 s, so this is the only commit besides rebalances)
  # and logs "CLOSED". Logs "ASSIGNED p,p" for every assignment.
  PK_CONSUMER_SCRIPT = <<~'RUBY' unless defined?(PK_CONSUMER_SCRIPT)
    stop = false
    trap("TERM") { stop = true } if OPTS[:trap]
    Sync do
      consumer = Async::Kafka::Consumer.new(bootstrap_servers: BOOT, group_id: ENV.fetch("PK_GROUP"), client_id: "member-a",
        auto_offset_reset: :earliest, enable_auto_commit: true, auto_commit_interval: 60,
        session_timeout: OPTS[:session_timeout], heartbeat_interval: 1, rebalance_timeout: 30)
      consumer.subscribe([TOPIC], on_assigned: ->(partitions) {note "ASSIGNED", partitions.map(&:partition).sort.join(",")})
      until stop
        consumer.poll(timeout: 0.2, max_records: 20).each do |r|
          note "S", r.partition, r.offset
          sleep 0.003
          note "D", r.partition, r.offset
        end
      end
      note "STOPPING"
      consumer.close
      note "CLOSED"
    end
  RUBY

  # Async::Kafka.consume (a Processor) with the SIGTERM handler of examples/consume_standalone.rb; `consume` returns nil
  # on the Interrupt after the graceful shutdown. Commits only on revoke and shutdown (commit_interval 60 s).
  PK_PROCESSOR_SCRIPT = <<~'RUBY' unless defined?(PK_PROCESSOR_SCRIPT)
    trap("TERM") { Thread.main.raise(Interrupt) } if OPTS[:trap]
    Async::Kafka.consume([TOPIC], bootstrap_servers: BOOT, group_id: ENV.fetch("PK_GROUP"), client_id: "member-a",
      auto_offset_reset: :earliest, commit: :batch, commit_interval: 60, session_timeout: OPTS[:session_timeout],
      heartbeat_interval: 1, rebalance_timeout: 30,
      on_assigned: ->(partitions) {note "ASSIGNED", partitions.map(&:partition).sort.join(",")}) do |message|
      note "S", message.partition, message.offset
      sleep 0.003
      note "D", message.partition, message.offset
    end
    note "CLOSED"
  RUBY

  # ---------------------------------------------------------------------------------------------------------------

  describe "Process kills and signals against a real broker" do
    PK_PARTITIONS = 3

    with "an idempotent producer killed with SIGKILL" do
      it "leaves a gap-free prefix per partition, never loses an acknowledged record and duplicates only what the application resends" do
        topic = pk_topic("pk-idem", PK_PARTITIONS)
        pk_children do |spawn|
          first = spawn.call(PK_IDEMPOTENT_SCRIPT, env: {"PK_TOPIC" => topic}, opts: {from: 0, to: 300_000, partitions: PK_PARTITIONS})
          expect(pk_until(30) {first.count("ACK") >= 500}).to be_truthy
          first.signal(:KILL)
          status = first.status(10)
          expect(status.signaled? && status.termsig == Signal.list["KILL"]).to be == true

          produced = first.with("P").map {|_, n| n.to_i}
          acked = first.with("ACK").to_h {|_, n, partition, offset| [n.to_i, [partition.to_i, offset.to_i]]}
          expect(first.count("FAIL")).to be == 0
          expect(first.count("DONE")).to be == 0 # it was killed in the middle of its run, with records still in flight

          Sync do
            rows = pk_read(topic, PK_PARTITIONS)
            values = rows.map {|_, _, value, _| value}
            expect(values.uniq.size).to be == values.size # one session of one producer never duplicates (idempotence)
            present = rows.to_h {|partition, offset, value, _| [value.delete_prefix("v").to_i, [partition, offset]]}
            # 1. what was acknowledged is in the log, at exactly the acknowledged place
            acked.each do |n, (partition, offset)|
              expect(present[n]&.first).to be == partition
              expect(present[n]&.last).to be == offset if offset >= 0
            end
            # 2. per partition the log holds a gap-free prefix of the sequence that was sent: a record is never
            # written without its predecessors, so what is missing is a tail (it may include some acknowledged-less
            # records that the broker did write)
            PK_PARTITIONS.times do |partition|
              sent = produced.select {|n| n % PK_PARTITIONS == partition}
              in_log = sent.select {|n| present.key?(n)}
              expect(in_log).to be == sent.first(in_log.size)
              expect(rows.select {|p, *_| p == partition}.map {|_, offset, *_| offset}).to be == (0...in_log.size).to_a
            end
            written = present.keys
            expect((written - produced).empty?).to be == true # nothing the child did not accept
            unacked = produced - acked.keys
            lost = unacked - written
            puts "idempotent SIGKILL: #{produced.size} accepted, #{acked.size} acknowledged, #{written.size} in the log " \
              "(#{(written - acked.keys).size} written but never acknowledged), #{lost.size} accepted and absent"

            # 3. a new process (new producer id) that resends the records it never saw acknowledged duplicates exactly
            # those the dead one had written: idempotence does not span restarts
            second = spawn.call(PK_IDEMPOTENT_SCRIPT, env: {"PK_TOPIC" => topic}, opts: {numbers: unacked, partitions: PK_PARTITIONS})
            expect(pk_until(60) {second.count("DONE") == 1}).to be_truthy
            expect(second.count("FAIL")).to be == 0
            expect(second.status(10)&.success?).to be == true
            after = pk_read(topic, PK_PARTITIONS).group_by {|_, _, value, _| value.delete_prefix("v").to_i}.transform_values(&:size)
            expect(after.keys.sort).to be == (acked.keys | written | unacked).sort
            acked.each_key {|n| expect(after[n]).to be == 1}
            unacked.each {|n| expect(after[n]).to be == (present.key?(n) ? 2 : 1)}
          end
        end
      end
    end

    with "a transactional producer killed with SIGKILL" do
      it "mid-transaction: the open transaction is aborted by the next owner of the transactional id, at once and not after the transaction timeout" do
        topic = pk_topic("pk-txn-open", PK_PARTITIONS)
        tid = pk_unique("pk-tid")
        pk_children do |spawn|
          env = {"PK_TOPIC" => topic, "PK_TID" => tid}
          first = spawn.call(PK_TXN_SCRIPT, env: env, opts: {first: 1, last: 10, open_at: 4, partitions: PK_PARTITIONS})
          expect(pk_until(30) {first.count("OPEN") == 1}).to be_truthy
          first.signal(:KILL)
          first.status(10)
          expect(first.with("COMMITTED").map(&:last)).to be == %w[1 2 3]
          Sync do
            # the records of transaction 4 are in the log, but not stable: a read_committed consumer stops before them
            # (the last stable offset is held back by the open transaction), a read_uncommitted one sees them
            expect(pk_read(topic, PK_PARTITIONS).size).to be == 40
            expect(pk_read(topic, PK_PARTITIONS, isolation: :read_committed, timeout: 20).map {|_, _, v, _| v}.sort)
              .to be == (1..3).flat_map {|i| 10.times.map {|j| "t#{i}-#{j}"}}.sort
          end
          started = pk_clock
          second = spawn.call(PK_TXN_SCRIPT, env: env, opts: {first: 5, last: 6, partitions: PK_PARTITIONS})
          expect(pk_until(30) {second.count("INIT") == 1}).to be_truthy
          init_after = pk_clock - started
          expect(pk_until(30) {second.count("DONE") == 1}).to be_truthy
          expect(second.status(10)&.success?).to be == true
          Sync do
            committed = pk_read(topic, PK_PARTITIONS, isolation: :read_committed).map {|_, _, v, _| v}
            expect(committed.sort).to be == [1, 2, 3, 5, 6].flat_map {|i| 10.times.map {|j| "t#{i}-#{j}"}}.sort
            expect(committed.uniq.size).to be == committed.size
            # the aborted records are still in the log (read_uncommitted), behind an abort marker, never visible to read_committed
            expect(pk_read(topic, PK_PARTITIONS).map {|_, _, v, _| v}.sort)
              .to be == [1, 2, 3, 4, 5, 6].flat_map {|i| 10.times.map {|j| "t#{i}-#{j}"}}.sort
          end
          puts "transactional SIGKILL mid-transaction: the new owner was initialised #{init_after.round(2)} s after it started (transaction_timeout 60 s)"
          expect(init_after).to be < 30
        end
      end

      it "mid-transaction, the old process still alive (a zombie): the new owner fences it, its commit fails with ProducerFencedError" do
        topic = pk_topic("pk-txn-zombie", PK_PARTITIONS)
        tid = pk_unique("pk-tid")
        go = Tempfile.new("pk-go")
        go_path = go.path
        go.close!
        pk_children do |spawn|
          env = {"PK_TOPIC" => topic, "PK_TID" => tid}
          old = spawn.call(PK_TXN_SCRIPT, env: env, opts: {first: 1, last: 4, open_at: 2, go: go_path, partitions: PK_PARTITIONS})
          expect(pk_until(30) {old.count("OPEN") == 1}).to be_truthy
          fresh = spawn.call(PK_TXN_SCRIPT, env: env, opts: {first: 11, last: 12, partitions: PK_PARTITIONS})
          expect(pk_until(30) {fresh.count("DONE") == 1}).to be_truthy
          File.write(go_path, "go")
          expect(old.status(30)&.success?).to be == true
          expect(old.with("FENCED").map(&:last)).to be == ["Async::Kafka::ProducerFencedError"]
          expect(old.count("COMMITTED")).to be == 1 # transaction 1 only
          Sync do
            committed = pk_read(topic, PK_PARTITIONS, isolation: :read_committed).map {|_, _, v, _| v}
            expect(committed.sort).to be == [1, 11, 12].flat_map {|i| 10.times.map {|j| "t#{i}-#{j}"}}.sort
          end
        ensure
          File.delete(go_path) if File.exist?(go_path)
        end
      end

      it "again and again around commit_transaction: each transaction is all or nothing, every acknowledged commit is visible, nothing twice" do
        topic = pk_topic("pk-txn-commit", PK_PARTITIONS)
        tid = pk_unique("pk-tid")
        pk_children do |spawn|
          env = {"PK_TOPIC" => topic, "PK_TID" => tid}
          children = []
          3.times do |round|
            child = spawn.call(PK_TXN_SCRIPT, env: env, opts: {first: round * 10_000, last: round * 10_000 + 5_000, partitions: PK_PARTITIONS})
            children << child
            expect(pk_until(30) {child.count("COMMITTING") >= 15}).to be_truthy
            # kill in the middle of the next commit_transaction: as soon as the child announces it (plus a few ms)
            seen = child.count("COMMITTING")
            pk_until(10) {child.count("COMMITTING") > seen}
            sleep [0, 0.002, 0.005][round] # a different distance into the commit each round
            child.signal(:KILL)
            child.status(10)
          end
          finisher = spawn.call(PK_TXN_SCRIPT, env: env, opts: {first: 30_000, last: 30_002, partitions: PK_PARTITIONS})
          expect(pk_until(60) {finisher.count("DONE") == 1}).to be_truthy
          Sync do
            rows = pk_read(topic, PK_PARTITIONS, isolation: :read_committed)
            by_txn = rows.group_by {|_, _, value, _| value[/\At(\d+)-/, 1].to_i}
            expect(rows.map {|_, _, v, _| v}.uniq.size).to be == rows.size
            expect(by_txn.values.map(&:size).uniq - [10]).to be == [] # all or nothing: never a partial transaction
            committed = (children + [finisher]).flat_map {|c| c.with("COMMITTED").map {|_, i| i.to_i}}
            expect((committed - by_txn.keys).empty?).to be == true # acknowledged commits are visible
            ambiguous = children.map {|c| c.with("COMMITTING").map {|_, i| i.to_i}.last}.reject {|i| committed.include?(i)}
            expect((by_txn.keys - committed - ambiguous).empty?).to be == true # nothing visible that was never committing
            puts "transactional SIGKILL around commit: #{committed.size} acknowledged commits, #{(by_txn.keys - committed).size} of " \
              "#{ambiguous.size} killed-in-commit transactions turned out committed, #{ambiguous.size - (by_txn.keys - committed).size} aborted"
          end
        end
      end
    end

    with "a consume-transform-produce loop killed with SIGKILL" do
      { "produced" => "after producing, before send_offsets_to_transaction", "offsets_sent" => "after send_offsets_to_transaction, before commit_transaction" }.each do |phase, label|
        it "#{label}: after the restart every input record is in the output exactly once and the group offsets agree" do
          input = pk_topic("pk-ctp-in", PK_PARTITIONS)
          output = pk_topic("pk-ctp-out", PK_PARTITIONS)
          total = pk_produce_inputs(input, 200, PK_PARTITIONS)
          group = pk_unique("pk-ctp-g")
          tid = pk_unique("pk-ctp-tid")
          pk_children do |spawn|
            env = {"PK_TOPIC" => input, "PK_GROUP" => group, "PK_TID" => tid}
            first = spawn.call(PK_CTP_SCRIPT, env: env, opts: {out: output, open_at: 4, open_phase: phase})
            expect(pk_until(60) {first.count("OPEN") == 1}).to be_truthy
            in_flight = first.with("OPEN").first.last.to_i
            first.signal(:KILL)
            first.status(10)
            before = first.with("COMMITTED").sum {|_, n| n.to_i}
            expect(pk_committed(group).values.sum).to be == before # the open transaction committed no offsets

            second = spawn.call(PK_CTP_SCRIPT, env: env, opts: {out: output})
            expect(pk_until(90) {second.count("DONE") == 1}).to be_truthy
            expect(second.status(10)&.success?).to be == true
            Sync do
              visible = pk_read(output, PK_PARTITIONS, isolation: :read_committed).map {|_, _, v, _| v}
              expect(visible.sort).to be == total.times.map {|i| "o:in-#{i}"}.sort
              # the aborted records are still in the log
              expect(pk_read(output, PK_PARTITIONS).size).to be == total + in_flight
            end
            expect(pk_committed(group).values.sum).to be == total
            puts "CTP SIGKILL #{phase}: #{before} records committed by the first process, #{in_flight} in the aborted transaction, " \
              "#{second.with("COMMITTED").sum {|_, n| n.to_i}} by the second"
          end
        end
      end

      it "at an arbitrary moment, twice in a row: still exactly once" do
        input = pk_topic("pk-ctp-in", PK_PARTITIONS)
        output = pk_topic("pk-ctp-out", PK_PARTITIONS)
        total = pk_produce_inputs(input, 600, PK_PARTITIONS)
        group = pk_unique("pk-ctp-g")
        tid = pk_unique("pk-ctp-tid")
        pk_children do |spawn|
          env = {"PK_TOPIC" => input, "PK_GROUP" => group, "PK_TID" => tid}
          killed = 2.times.map do
            child = spawn.call(PK_CTP_SCRIPT, env: env, opts: {out: output, open_at: -1, pause: 0.01})
            expect(pk_until(90) {child.count("COMMITTED") >= 8}).to be_truthy
            child.signal(:KILL)
            child.status(10)
            child
          end
          last = spawn.call(PK_CTP_SCRIPT, env: env, opts: {out: output})
          expect(pk_until(90) {last.count("DONE") == 1}).to be_truthy
          Sync do
            visible = pk_read(output, PK_PARTITIONS, isolation: :read_committed).map {|_, _, v, _| v}
            expect(visible.sort).to be == total.times.map {|i| "o:in-#{i}"}.sort
          end
          expect(pk_committed(group).values.sum).to be == total
          puts "CTP SIGKILL at random: committed transactions #{killed.map {|c| c.count("COMMITTED")}.inspect} before the kills, " \
            "#{last.count("COMMITTED")} by the last process"
        end
      end
    end

    with "a plain producer application that receives a signal while records are buffered" do
      def pk_signal_producer(spawn, topic, signal, **opts)
        child = spawn.call(PK_SIGNAL_PRODUCER_SCRIPT, env: {"PK_TOPIC" => topic}, opts: {partitions: PK_PARTITIONS, **opts})
        expect(pk_until(30) {child.count("READY") == 1}).to be_truthy
        expect(child.count("ACK")).to be == 0 # linger is 30 s: nothing was sent yet, everything is only buffered
        child.signal(signal)
        child
      end

      def pk_delivered(topic) = Sync {pk_read(topic, PK_PARTITIONS).map {|_, _, value, _| value}.sort}

      %w[TERM INT].each do |signal|
        it "that traps SIG#{signal} and calls close: all 200 accepted records are delivered, within the close timeout" do
          topic = pk_topic("pk-sig-flag", PK_PARTITIONS)
          pk_children do |spawn|
            child = pk_signal_producer(spawn, topic, signal, handler: "flag")
            expect(child.status(30)&.success?).to be == true
            expect(child.count("SIGNAL")).to be == 1
            closed = child.with("CLOSED").first
            expect(closed).not.to be_nil
            expect(closed.last.to_f).to be < 10
            expect(child.count("ACK")).to be == 200
            expect(pk_delivered(topic)).to be == 200.times.map {|n| "v#{n}"}.sort
            puts "producer trapping SIG#{signal}: close took #{closed.last.to_f.round(3)} s, 200 of 200 delivered"
          end
        end

        it "that turns SIG#{signal} into an Interrupt inside Producer.open: the ensure closes, so all 200 are delivered" do
          topic = pk_topic("pk-sig-open", PK_PARTITIONS)
          pk_children do |spawn|
            child = pk_signal_producer(spawn, topic, signal, handler: "interrupt")
            expect(child.status(30)).not.to be_nil
            expect(child.with("ENSURE").size).to be == 1
            expect(pk_delivered(topic)).to be == 200.times.map {|n| "v#{n}"}.sort
          end
        end
      end

      # Ruby's default handling (no trap): the signal raises SignalException (SIGINT: Interrupt) in the main thread, the
      # reactor ends, and the library closes its clients in the ensure of Sync (see Async::Kafka::Teardown). The process
      # still ends with the signal's own status.
      %w[TERM INT].each do |signal|
        {"Producer.open" => {}, "Producer.new with close in an ensure" => {ensure_close: true},
         "a Producer that is never closed" => {no_close: true}}.each do |label, opts|
          it "without a handler, SIG#{signal} with #{label}: all 200 accepted records are delivered, the process ends with the signal" do
            topic = pk_topic("pk-sig-none", PK_PARTITIONS)
            pk_children do |spawn|
              child = pk_signal_producer(spawn, topic, signal, handler: "none", **opts)
              status = child.status(30)
              if signal == "TERM"
                expect(status&.signaled? && status.termsig == Signal.list["TERM"]).to be == true
              else
                expect(child.count("INTERRUPT")).to be == 1 # the script rescues the Interrupt that SIGINT raises, and exits normally
              end
              expect(child.count("SIGNAL")).to be == 0
              expect(child.count("ACK")).to be == 200
              closed = child.with("CLOSED").first
              expect(closed.last.to_f).to be < 10 if closed
              expect(pk_delivered(topic)).to be == 200.times.map {|n| "v#{n}"}.sort
            end
          end
        end
      end

      it "without a handler, a second SIGTERM ends the process at once even when the application task ignores the first" do
        topic = pk_topic("pk-sig-twice", PK_PARTITIONS)
        pk_children do |spawn|
          child = pk_signal_producer(spawn, topic, "TERM", handler: "none", stubborn: true)
          expect(pk_until(10) {child.count("STUBBORN") == 1}).to be_truthy
          sleep 1
          expect(child.status(0)).to be_nil # waiting for the application task, like for SIGINT
          second = pk_clock
          child.signal("TERM")
          status = child.status(10)
          expect(status&.signaled?).to be == true
          expect(pk_clock - second).to be < 5
        end
      end
    end

    with "a consumer group member that receives SIGTERM" do
      # `script` runs in a child with a 30 s session timeout next to a second member in this process; SIGTERM goes to
      # the child in the middle of the run.
      # `trapped`: the child traps SIGTERM (Ruby's default handling otherwise). `exact`: the child must have finished
      # everything it started and committed exactly that (a plain Consumer that is cancelled in the middle of a batch
      # has auto-commit's at-most-once position for the records it already received: it only has to leave at once).
      def pk_leave_test(script, trapped:, label:, exact: true)
        topic = pk_topic("pk-leave", 4)
        group = pk_unique("pk-leave-g")
        total = 600
        session = 30
        pk_children do |spawn|
          Sync do
            mine = []
            assignments = []
            other = IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: "member-b", auto_offset_reset: :earliest,
              session_timeout: session, heartbeat_interval: 1, rebalance_timeout: 30)
            child = spawn.call(script, env: {"PK_TOPIC" => topic, "PK_GROUP" => group}, opts: {trap: trapped, session_timeout: session})
            begin
              expect(pk_until(60) {child.with("ASSIGNED").any? {|_, parts| parts == "0,1,2,3"}}).to be_truthy
              other.subscribe([topic], on_assigned: ->(parts) {assignments << [pk_clock, parts.map(&:partition).sort]})
              poller = Async::Task.current.async do
                loop do
                  other.poll(timeout: 0.2).each {|r| mine << [r.partition, r.offset]}
                end
              rescue IT::ConsumerClosedError
                nil
              end
              # two members: two partitions each
              expect(pk_until(60) {other.assignment.size == 2 && child.with("ASSIGNED").last&.last&.count(",") == 1}).to be_truthy
              pk_produce_inputs(topic, total, 4)
              expect(pk_until(60) {child.count("D") >= 60}).to be_truthy
              expect(pk_members(group).size).to be == 2

              signalled = pk_clock
              child.signal(:TERM)
              status = child.status(15)
              exited = pk_clock - signalled
              expect(status).not.to be_nil
              # B owns every partition again
              takeover = pk_until(40) {other.assignment.size == 4}
              takeover_after = pk_clock - signalled
              expect(takeover).to be_truthy
              done = child.with("D").map {|_, p, o| [p.to_i, o.to_i]}
              expect(exited).to be < 10
              expect(takeover_after).to be < 10 # LeaveGroup was sent: not the 30 s session timeout
              if trapped
                expect(status.success?).to be == true
                expect(child.count("CLOSED")).to be == 1
              else
                # the process still ends with the signal's own status
                expect(status.signaled? && status.termsig == Signal.list["TERM"]).to be == true
              end
              expect(pk_members(group).size).to be == 1 # only the other member is left
              if exact
                expect(child.with("S").size).to be == done.size # the child finished everything it started
                # the offsets the child committed on its way out are exactly what it processed
                mine_before_takeover = pk_committed(group)
                own_partitions = done.map(&:first).uniq
                own_partitions.each do |partition|
                  expect(mine_before_takeover[PK_TP[topic, partition]]).to be >= done.count {|p, _| p == partition}
                end
                expect(pk_until(60) {done.size + mine.size >= total}).to be_truthy
                expect(done.size + mine.size).to be == total # nothing lost, nothing reprocessed
                expect((done & mine).empty?).to be == true
                expect(mine.uniq.size).to be == mine.size
                other.commit
                expect(pk_committed(group).values.sum).to be == total
                puts "#{label}: exit #{exited.round(2)} s after SIGTERM, the other member owned all partitions after #{takeover_after.round(2)} s " \
                  "(session timeout 30 s), the child finished #{done.size} records, the other member #{mine.size}, none twice"
              else
                expect(pk_committed(group).values.sum).to be > 0 # it committed on its way out
                puts "#{label}: exit #{exited.round(2)} s after SIGTERM, the other member owned all partitions after #{takeover_after.round(2)} s (session timeout 30 s)"
              end
              poller.stop
            ensure
              other.close
            end
          end
        end
      end

      it "that traps it and closes the plain Consumer leaves the group at once and commits what it processed" do
        pk_leave_test(PK_CONSUMER_SCRIPT, trapped: true, label: "Consumer trapping SIGTERM")
      end

      it "that runs Async::Kafka.consume (Processor) with the SIGTERM handler of the examples finishes its handlers, commits and leaves" do
        pk_leave_test(PK_PROCESSOR_SCRIPT, trapped: true, label: "Processor with Interrupt handler")
      end

      it "without a handler (Ruby's default SIGTERM) commits and leaves the group at once, and the process ends with the signal" do
        pk_leave_test(PK_CONSUMER_SCRIPT, trapped: false, exact: false, label: "Consumer without a handler")
      end

      it "that runs Async::Kafka.consume without a handler finishes its handlers, commits and leaves, and the process ends with the signal" do
        pk_leave_test(PK_PROCESSOR_SCRIPT, trapped: false, label: "Processor without a handler")
      end
    end
  end
end
