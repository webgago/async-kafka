# frozen_string_literal: true

require "async/kafka"

describe "Async::Kafka::Processing commit policies" do
  Policy = Async::Kafka::Processing::CommitPolicy

  def clock
    @now ||= 100.0
    -> {@now}
  end

  def advance(seconds) = (@now += seconds)

  with "commit: :batch" do
    def batch(interval: 5, threshold: 1000) = Policy.build(:batch, interval: interval, threshold: threshold, clock: clock)

    it "is not due while nothing was resolved, and does not wait" do
      policy = batch
      expect(policy.due?).to be == false
      expect(policy.wait_time).to be_nil
    end

    it "is due after the interval since the first resolved message" do
      policy = batch
      policy.resolved
      expect(policy.due?).to be == false
      expect(policy.wait_time).to be == 5
      advance(3)
      policy.resolved
      expect(policy.wait_time).to be == 2
      advance(1.9)
      expect(policy.due?).to be == false
      advance(0.1)
      expect(policy.due?).to be == true
      expect(policy.wait_time).to be == 0
    end

    it "is due at the threshold before the interval" do
      policy = batch(threshold: 3)
      2.times {policy.resolved}
      expect(policy.due?).to be == false
      policy.resolved
      expect(policy.due?).to be == true
    end

    it "starts over after a commit: messages resolved meanwhile count towards the next one" do
      policy = batch(threshold: 2)
      2.times {policy.resolved}
      policy.committed!
      expect(policy.due?).to be == false
      expect(policy.pending).to be == 0
      advance(4)
      policy.resolved
      expect(policy.wait_time).to be == 5
    end

    it "can be forced, once" do
      policy = batch
      policy.force!
      expect(policy.due?).to be == true
      expect(policy.wait_time).to be == 0
      policy.committed!
      expect(policy.due?).to be == false
    end
  end

  with "commit: :message" do
    let(:policy) {Policy.build(:message, interval: 5, threshold: 1000, clock: clock)}

    it "is due as soon as one message was resolved, and never waits on a timer" do
      expect(policy.due?).to be == false
      expect(policy.wait_time).to be_nil
      policy.resolved
      expect(policy.due?).to be == true
      advance(100)
      policy.committed!
      expect(policy.due?).to be == false
    end

    it "covers messages resolved during a commit with the next one (coalescing)" do
      policy.resolved
      policy.committed!
      3.times {policy.resolved}
      expect(policy.due?).to be == true
      expect(policy.pending).to be == 3
      policy.committed!
      expect(policy.due?).to be == false
    end

    it "can be forced" do
      policy.force!
      expect(policy.due?).to be == true
    end
  end

  it "rejects an unknown mode" do
    expect {Policy.build(:sometimes, interval: 1, threshold: 1)}.to raise_exception(Async::Kafka::ConfigError, message: be =~ /commit must be :batch or :message/)
  end
end
