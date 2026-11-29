# frozen_string_literal: true

require "async/kafka"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Processing::OffsetTracker" do
  def tracker(offsets = [])
    Async::Kafka::Processing::OffsetTracker.new(TP["t", 0]).tap {|t| offsets.each {|o| t.delivered(o)}}
  end

  # The contiguous-prefix model: the lowest delivered offset that is not done, else last delivered + 1.
  def model(delivered, done)
    delivered.find {|o| !done.include?(o)} || (delivered.last + 1)
  end

  it "has no watermark before the first delivery and nothing to commit" do
    t = tracker
    expect(t.watermark).to be_nil
    expect(t.advanced?).to be == false
    expect(t.empty?).to be == true
  end

  it "starts at the first delivered offset and advances as the prefix completes" do
    t = tracker([10, 11, 12])
    expect(t.watermark).to be == 10
    expect(t.advanced?).to be == false
    expect(t.done(11)).to be == false
    expect(t.watermark).to be == 10
    expect(t.done(10)).to be == true
    expect(t.watermark).to be == 12
    expect(t.done(12)).to be == true
    expect(t.watermark).to be == 13
    expect(t.advanced?).to be == true
    expect(t.pending).to be == 0
  end

  it "does not let holes in the offset sequence hold the watermark back" do
    t = tracker([0, 1, 5, 6, 9])
    [0, 1, 5].each {|o| t.done(o)}
    expect(t.watermark).to be == 6
    t.done(6)
    expect(t.watermark).to be == 9
    t.done(9)
    expect(t.watermark).to be == 10
  end

  it "never passes a failed offset, however many later ones are done" do
    t = tracker([0, 1, 2, 3])
    t.done(0)
    t.fail(1)
    t.done(2)
    t.done(3)
    expect(t.watermark).to be == 1
    expect(t.failed?).to be == true
    expect(t.pending).to be == 0
  end

  it "treats skip like done" do
    t = tracker([0, 1])
    t.skip(1)
    t.done(0)
    expect(t.watermark).to be == 2
  end

  it "keeps a first-delivery watermark that is not zero uncommittable until something finished" do
    t = tracker([7, 8])
    t.fail(7)
    t.done(8)
    expect(t.advanced?).to be == false
  end

  it "rejects offsets that do not increase, and finishing an offset twice or one never delivered" do
    t = tracker([3, 4])
    expect {t.delivered(4)}.to raise_exception(ArgumentError, message: be =~ /t-0.*must increase/)
    expect {t.done(9)}.to raise_exception(ArgumentError, message: be =~ /not delivered/)
    t.done(3)
    expect {t.done(3)}.to raise_exception(ArgumentError, message: be =~ /not delivered or is already finished/)
    expect {t.fail(3)}.to raise_exception(ArgumentError)
  end

  it "matches the contiguous-prefix model for random completion orders (property)" do
    random = Random.new(42)
    200.times do
      delivered = []
      offset = random.rand(0..50)
      random.rand(1..60).times do
        delivered << offset
        offset += random.rand(1..4)
      end
      t = tracker(delivered)
      done = []
      delivered.shuffle(random: random).each do |o|
        t.done(o)
        done << o
        expect(t.watermark).to be == model(delivered, done)
      end
      expect(t.watermark).to be == delivered.last + 1
    end
  end

  it "matches the model when some offsets fail and when delivery interleaves with completion (property)" do
    random = Random.new(7)
    200.times do
      t = tracker
      delivered = []
      done = []
      failed = []
      pending = []
      offset = 0
      80.times do
        if pending.empty? || random.rand < 0.5
          offset += random.rand(1..3)
          t.delivered(offset)
          delivered << offset
          pending << offset
        else
          o = pending.delete_at(random.rand(pending.size))
          if random.rand < 0.1
            t.fail(o)
            failed << o
          else
            t.done(o)
            done << o
          end
        end
        blocked = delivered.find {|d| !done.include?(d)}
        expected = blocked || (delivered.last + 1)
        expect(t.watermark).to be == expected
      end
    end
  end

  it "stays cheap for a long run (the finished prefix is compacted)" do
    t = tracker
    5000.times {|i| t.delivered(i)}
    5000.times {|i| t.done(i)}
    expect(t.watermark).to be == 5000
    expect(t.instance_variable_get(:@offsets).size).to be < 5000
  end

  it "counts the offsets the watermark has not passed yet as outstanding" do
    t = tracker([0, 1, 2, 3])
    expect(t.outstanding).to be == 4
    t.done(2)
    t.done(3)
    expect(t.outstanding).to be == 4 # finished, but stuck behind 0 and 1
    t.done(0)
    expect(t.outstanding).to be == 3 # 0 is behind the watermark now; 1 holds it
    t.done(1)
    expect(t.outstanding).to be == 0
    expect(t.watermark).to be == 4
  end
end
