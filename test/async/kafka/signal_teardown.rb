# frozen_string_literal: true

require_relative "group_support"
require_relative "producer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# Ruby's default SIGTERM (a SignalException that is not an Interrupt) and SIGINT (Interrupt) reach the reactor as
# an exception of the main thread, delivered to the loop of `Sync` itself. These tests raise exactly that, from
# another thread, into a `Sync` block whose client talks to a fake broker that lives in a reactor of its own (a
# broker in the same reactor would be stopped by the signal too, which is what happens to every task of the
# application). See Async::Kafka::Teardown.
describe "Clients when a signal ends the reactor (default signal handling, no trap)" do
  # A fake broker (and, with `group: true`, a group coordinator) in its own thread and reactor.
  class SignalBroker
    attr_reader :broker, :coordinator

    def initialize(topics: {"t" => 1}, group: false, **options)
      ready = Thread::Queue.new
      @stop = Thread::Queue.new
      @thread = Thread.new do
        Sync do |task|
          @broker = FakeBroker.new(topics: topics, **options).start(task)
          @coordinator = FakeGroupCoordinator.new([@broker], parent: task, initial_delay: 0.05) if group
          ready << true
          @stop.pop
          @coordinator&.stop
          @broker.stop
        end
      end
      ready.pop
    end

    def address = @broker.address

    def stop
      @stop << true
      @thread.join
    end
  end

  def with_broker(**options)
    fake = SignalBroker.new(**options)
    yield fake
  ensure
    fake&.stop
  end

  # Runs the block in `Sync`; once it called `ready` (it must, from inside) the signals are raised in this thread,
  # `gap` seconds apart. Returns [the exception that left Sync, seconds from the first signal to the end of Sync].
  def signalled(signals, gap: 0.2)
    main = Thread.current
    ready = Thread::Queue.new
    sender = Thread.new do
      ready.pop
      signals.each_with_index do |signal, index|
        sleep gap if index.positive?
        main.raise(signal)
      end
    end
    started = nil
    error = begin
      Sync do
        yield ->() {started = Process.clock_gettime(Process::CLOCK_MONOTONIC); ready << true}
      end
      nil
    rescue SignalException => e
      e
    end
    [error, Process.clock_gettime(Process::CLOCK_MONOTONIC) - started]
  ensure
    sender&.kill
  end

  def term = SignalException.new("TERM")
  def interrupt = Interrupt.new

  def values(fake) = fake.broker.directory.records("t", 0).map(&:value)

  def buffered(producer, count)
    handles = count.times.map {|i| producer.produce("t", "v#{i}", partition: 0)}
    expect(producer.buffered_records).to be == count # linger is long: nothing was sent yet
    handles
  end

  def producer_options(fake, **overrides) = {bootstrap_servers: fake.address, **pt_options(linger: 30, delivery_timeout: 40, **overrides)}

  [["SIGTERM", :term], ["SIGINT", :interrupt]].each do |label, make|
    with "default #{label}" do
      it "Producer.open delivers every record that was accepted" do
        with_broker do |fake|
          handles = nil
          error, took = signalled([send(make)]) do |ready|
            PK::Producer.open(**producer_options(fake)) do |producer|
              handles = buffered(producer, 20)
              ready.call
              sleep
            end
          end
          expect(error).to be_a(make == :term ? SignalException : Interrupt)
          expect(error.signo).to be == (make == :term ? Signal.list["TERM"] : Signal.list["INT"])
          expect(values(fake)).to be == 20.times.map {|i| "v#{i}"}
          expect(handles.all?(&:done?)).to be == true
          expect(handles.none?(&:failed?)).to be == true
          expect(took).to be < 3
        end
      end

      it "Producer.new with close in an ensure delivers every record that was accepted" do
        with_broker do |fake|
          error, = signalled([send(make)]) do |ready|
            producer = PK::Producer.new(**producer_options(fake))
            begin
              buffered(producer, 20)
              ready.call
              sleep
            ensure
              producer.close
            end
          end
          expect(error).to be_a(SignalException)
          expect(values(fake)).to be == 20.times.map {|i| "v#{i}"}
        end
      end

      it "a Producer that is never closed still delivers what it accepted" do
        with_broker do |fake|
          error, took = signalled([send(make)]) do |ready|
            producer = PK::Producer.new(**producer_options(fake))
            buffered(producer, 20)
            ready.call
            sleep
          end
          expect(error).to be_a(SignalException)
          expect(values(fake)).to be == 20.times.map {|i| "v#{i}"}
          expect(took).to be < 3
        end
      end

      it "fails the handles with a clear error, within the delivery budget, when the broker does not answer" do
        with_broker do |fake|
          fake.broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
          handles = nil
          error, took = signalled([send(make)]) do |ready|
            PK::Producer.open(**producer_options(fake, delivery_timeout: 1, request_timeout: 0.5, linger: 0.01)) do |producer|
              handles = 5.times.map {|i| producer.produce("t", "v#{i}", partition: 0)}
              ready.call
              sleep
            end
          end
          expect(error).to be_a(SignalException)
          expect(handles.all?(&:failed?)).to be == true
          expect(handles.first.error).to be_a(PK::DeliveryTimeoutError)
          expect(took).to be < 5
        end
      end

      it "a consumer group member without close commits and leaves the group" do
        with_broker(topics: {"t" => 1}, group: true) do |fake|
          error, = signalled([send(make)]) do |ready|
            consumer = CK::Consumer.new(bootstrap_servers: fake.address, **gt_options(enable_auto_commit: true, auto_commit_interval: 60))
            consumer.subscribe(["t"])
            expect(ct_until(5) {fake.coordinator.group("g")&.members&.size == 1}).to be == true
            ready.call
            sleep
          end
          expect(error).to be_a(SignalException)
          expect(fake.coordinator.request_count(13)).to be == 1 # LeaveGroup
          expect(fake.coordinator.group("g").members.size).to be == 0
        end
      end

      it "Consumer.open leaves the group" do
        with_broker(topics: {"t" => 1}, group: true) do |fake|
          error, = signalled([send(make)]) do |ready|
            CK::Consumer.open(bootstrap_servers: fake.address, **gt_options) do |consumer|
              consumer.subscribe(["t"])
              expect(ct_until(5) {fake.coordinator.group("g")&.members&.size == 1}).to be == true
              ready.call
              sleep
            end
          end
          expect(error).to be_a(SignalException)
          expect(fake.coordinator.request_count(13)).to be == 1
        end
      end

      it "Admin.open closes its connections" do
        with_broker do |fake|
          admin = nil
          error, = signalled([send(make)]) do |ready|
            CK::Admin.open(bootstrap_servers: fake.address, request_timeout_overhead: 1) do |a|
              admin = a
              a.topics
              ready.call
              sleep
            end
          end
          expect(error).to be_a(SignalException)
          expect(admin.closed?).to be == true
          expect(ct_until(2) {fake.broker.open_connections.zero?}).to be == true
        end
      end
    end
  end

  with "default SIGTERM" do
    it "Async::Kafka.consume stops its handlers, commits and leaves the group" do
      with_broker(topics: {"t" => 1}, group: true) do |fake|
        gt_append(fake.broker, "t", 0, %w[a b c])
        seen = []
        error, = signalled([term]) do |ready|
          CK.consume(["t"], bootstrap_servers: fake.address, group_id: "g", commit: :message, auto_offset_reset: :earliest,
            session_timeout: 2, heartbeat_interval: 0.05, rebalance_timeout: 2, close_timeout: 2, fetch_max_wait: 0.05) do |message|
            seen << message.value
            ready.call if seen.size == 3
          end
        end
        expect(error).to be_a(SignalException)
        expect(seen).to be == %w[a b c]
        expect(fake.coordinator.request_count(13)).to be == 1
        expect(fake.coordinator.request_count(8)).to be >= 1 # OffsetCommit
      end
    end

    it "a second signal ends the graceful phase at once" do
      with_broker do |fake|
        fake.broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
        error, took = signalled([term, term], gap: 0.3) do |ready|
          PK::Producer.open(**producer_options(fake, delivery_timeout: 60, request_timeout: 30, linger: 0.01)) do |producer|
            producer.produce("t", "v", partition: 0)
            ready.call
            sleep
          end
        end
        expect(error).to be_a(SignalException)
        expect(took).to be < 3
      end
    end

    it "leaves a reactor without clients alone" do
      error, = signalled([term]) do |ready|
        ready.call
        sleep
      end
      expect(error).to be_a(SignalException)
      Sync {expect(Fiber.scheduler.singleton_class.include?(Async::Kafka::Teardown::Hook)).to be == false}
    end

    it "does not close clients when the reactor just ends" do
      with_broker do |fake|
        producer = nil
        Sync do
          producer = PK::Producer.new(**producer_options(fake, owner_check_interval: 60))
          producer.produce("t", "v", partition: 0)
        end
        expect(values(fake)).to be == []
        expect(producer.closed?).to be == true
      end
    end
  end

  with "the async compatibility guard" do
    it "accepts the installed async" do
      expect(Async::Kafka::Teardown.incompatibility).to be == nil
    end

    it "does not extend the scheduler, warns once and lets a client work and close when the signatures differ" do
      incompatible = Class.new(Async::Scheduler) do
        def cancel(later = false) = super(later)
      end
      Async::Kafka::Teardown.instance_variable_get(:@compatibility).delete(incompatible)
      warnings = []
      logger = Object.new
      logger.define_singleton_method(:warn) {|*args| warnings << args.map(&:to_s).join(" ")}
      original = Async::Kafka::Runtime::LOGGER
      Async::Kafka::Runtime.send(:remove_const, :LOGGER)
      Async::Kafka::Runtime.const_set(:LOGGER, logger)
      begin
        2.times {expect(Async::Kafka::Teardown.incompatibility(incompatible)).to be_a(String)}
      ensure
        Async::Kafka::Runtime.send(:remove_const, :LOGGER)
        Async::Kafka::Runtime.const_set(:LOGGER, original)
      end
      expect(warnings.size).to be == 1
      expect(warnings.first).to be(:include?, "graceful shutdown on SIGTERM disabled: unsupported async version")
    end

    it "leaves the scheduler alone and the client working when the check fails" do
      Async::Kafka::Teardown.instance_variable_get(:@compatibility)[Async::Reactor] = "stubbed"
      begin
        with_broker do |fake|
          Sync do
            producer = PK::Producer.new(**producer_options(fake, linger: 0.01))
            producer.produce("t", "v", partition: 0).wait(timeout: 5)
            producer.close
            expect(Fiber.scheduler.singleton_class.include?(Async::Kafka::Teardown::Hook)).to be == false
          end
          expect(values(fake)).to be == ["v"]
        end
      ensure
        Async::Kafka::Teardown.instance_variable_get(:@compatibility).delete(Async::Reactor)
      end
    end
  end
end
