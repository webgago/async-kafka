# frozen_string_literal: true

require_relative "group_support"
require_relative "producer_support"

describe "Async::Kafka::ClientLifecycle" do
  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  describe "a second close from another fiber" do
    it "waits for the first one on a producer" do
      pt_run(topics: {"t" => 1}) do |producer, _broker, task|
        callback_done = false
        producer.produce("t", "a") {|_handle| sleep 0.3; callback_done = true} # the close waits for this callback
        first_finished = nil
        first = task.async {producer.close; first_finished = now}
        sleep 0.1 # the first close is now waiting for the callback
        expect(callback_done).to be == false
        expect(producer.closed?).to be == true
        producer.close
        expect(callback_done).to be == true
        first.wait
        expect(producer.closed?).to be == true
      end
    end

    it "waits for the first one on a consumer in a group (callbacks, final commit, LeaveGroup)" do
      gt_run do |broker, _coordinator, events, task|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, on_revoked: ->(_) {sleep 0.3; events << [:revoke_done]})
        expect(gt_stable(consumer)).to be == true
        first = task.async {consumer.close}
        sleep 0.1 # the first close is running on_revoked
        expect(events.count {|e| e[0] == :revoke_done}).to be == 0
        expect(consumer.closed?).to be == true
        started = now
        consumer.close
        # when the second close returns, the first one has run the callback and left the group
        expect(events.count {|e| e[0] == :revoke_done}).to be == 1
        expect(events.count {|e| e[0] == :leave}).to be == 1
        expect(now - started).to be > 0.1
        first.wait
      end
    end

    it "waits for the commits the first close is settling on a consumer without a group callback" do
      gt_run do |broker, _coordinator, events, task|
        consumer = gt_consumer(broker, "c1", enable_auto_commit: false)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        closers = 3.times.map {task.async {consumer.close; consumer.closed?}}
        expect(closers.map(&:wait)).to be == [true, true, true]
        expect(events.count {|e| e[0] == :leave}).to be == 1
      end
    end
  end

  describe "Consumer#close from a rebalance callback" do
    it "does not wait for the close that is waiting for the callback" do
      gt_run do |broker, _coordinator, events, task|
        consumer = gt_consumer(broker, "c1")
        returned = []
        gt_subscribe(consumer, "c1", events, on_revoked: ->(_) {consumer.close; returned << :from_callback})
        expect(gt_stable(consumer)).to be == true
        closer = task.async {consumer.close}
        finished = begin
          task.with_timeout(3) {closer.wait}
          true
        rescue Async::TimeoutError
          false
        ensure
          closer.stop
        end
        expect(finished).to be == true
        expect(returned).to be == [:from_callback]
      end
    end
  end

  describe "close_once" do
    it "runs the body for one caller, makes the others wait, and survives a failing body" do
      Sync do |task|
        host = Class.new do
          include Async::Kafka::ClientLifecycle
          public :close_once, :close_started?
        end.new
        ran = 0
        order = []
        first = task.async do
          host.close_once do
            ran += 1
            sleep 0.1
            order << :body_done
            raise "boom"
          end
        rescue RuntimeError
          order << :first_raised
        end
        sleep 0.01
        expect(host.close_started?).to be == true
        expect(host.close_once {ran += 1}).to be == false
        order << :second_returned
        first.wait
        expect(ran).to be == 1
        expect(order.first).to be == :body_done # the second caller returned only after the body finished
      end
    end
  end
end
