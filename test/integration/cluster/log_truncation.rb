# frozen_string_literal: true

# KIP-320 on a real cluster: an unclean leader election cuts the log below the position of two consumers.
# Inert unless KAFKA_CLUSTER is set.
#
# Deterministic recipe (topic with min.insync.replicas=1 and unclean.leader.election.enable=true, replicas L, F1, F2):
#   1. 20 records with all three replicas in sync;
#   2. stop F1 and F2, wait until the ISR is {L} (replica.lag.time.max.ms is 5 s in the compose file);
#   3. 30 more records, only on L; both consumers read all 50 (their position is 50, leader epoch e);
#   4. stop L, start F1 only: the controller elects it (unclean, its log ends at 20), 5 new records go to F1 (epoch e+1);
#   5. the consumers' next Fetch carries last_fetched_epoch e and offset 50: F1 answers with a diverging epoch (end
#      offset 20). With auto_offset_reset :none the consumer raises LogTruncationError, with :earliest it logs a warning
#      and reads the 5 new records from offset 20.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  describe "Consumer after an unclean leader election" do
    it "detects the truncation of the log below its position (KIP-320)" do
      topic = cl_create_topic("cl-truncation", configs: {"min.insync.replicas" => 1, "unclean.leader.election.enable" => true})
      tp = TP[topic, 0]
      info = cl_partition(topic)
      leader = info.leader
      first, second = (info.replicas - [leader]).sort
      puts "  leader #{leader}, replicas #{info.replicas.inspect}; the survivor of the election will be node #{first}"

      cl_produce(topic, Array.new(20) {|i| "before-#{i}"})
      cl_stop(first)
      cl_stop(second)
      cl_wait_partition(topic, isr: [leader], seconds: 90)
      cl_produce(topic, Array.new(30) {|i| "lost-#{i}"}, acks: 1)

      logger = ClLogger.new
      Sync do
        strict = cl_consumer(auto_offset_reset: :none)
        strict.assign([tp], offsets: {tp => 0})
        lenient = cl_consumer(auto_offset_reset: :earliest, logger: logger)
        lenient.assign([tp])
        [strict, lenient].each do |consumer|
          got = 0
          deadline = cl_clock + 60
          got += consumer.poll(timeout: 1.0).size while got < 50 && cl_clock < deadline
          expect(got).to be == 50
        end

        cl_stop(leader)
        cl_start(first)
        survivor = cl_wait_partition(topic, leader: first, seconds: 120)
        puts "  new leader #{survivor.leader} at epoch #{survivor.leader_epoch}, ISR #{survivor.isr.inspect}"
        cl_produce(topic, Array.new(5) {|i| "after-#{i}"}, acks: 1)

        error = nil
        deadline = cl_clock + 90
        until error || cl_clock > deadline
          begin
            strict.poll(timeout: 1.0)
          rescue IT::LogTruncationError => e
            error = e
          end
        end
        expect(error).not.to be_nil
        puts "  strict consumer: #{error.message}"
        expect(error.offset).to be == 50
        expect(error.divergent_offset).to be == 20

        records = []
        deadline = cl_clock + 90
        records.concat(lenient.poll(timeout: 1.0)) while records.size < 5 && cl_clock < deadline
        expect(records.map(&:value)).to be == Array.new(5) {|i| "after-#{i}"}
        expect(records.map(&:offset)).to be == (20...25).to_a
        warning = logger.warnings.find {|line| line.include?("truncated")}
        puts "  lenient consumer warning: #{warning}"
        expect(warning).not.to be_nil
        strict.close
        lenient.close
      end
    ensure
      cl_restore(topic)
    end
  end
end
