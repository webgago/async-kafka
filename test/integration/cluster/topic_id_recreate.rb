# frozen_string_literal: true

# B-01 follow-up: topic ids (Fetch v13+, KIP-516) when a topic is deleted and created again under the same name. The new
# topic has a new id; a consumer that still fetches by the old one gets UNKNOWN_TOPIC_ID or INCONSISTENT_TOPIC_ID (and,
# inside an incremental fetch session, FETCH_SESSION_TOPIC_ID_ERROR) and must move to the new id by itself. Inert unless
# KAFKA_CLUSTER is set; needs test/integration/cluster/docker-compose.yml.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  describe "Consumer on a topic that is deleted and created again" do
    A_COUNT = 40
    # The new topic gets fewer records than the old one (the consumer's position is beyond the end of the new log: it must
    # not be taken for a log truncation and moved to the end) or more (the position is inside the new log: it must not
    # silently skip the first records). Either way the consumer has to read all of them, from offset 0.
    SHORT = 10
    LONG = 60
    BOUND = 90

    def cl_admin_create(admin, topic)
      cl_wait("topic #{topic} to be created", seconds: 60, every: 1) do
        admin.create_topic(topic, partitions: 1, replication_factor: 3)
        true
      end
      cl_wait_partition(topic, 0, isr: [1, 2, 3])
    end

    def cl_poll_until(consumer, what, seconds: BOUND)
      records = []
      deadline = cl_clock + seconds
      records.concat(consumer.poll(timeout: 0.5)) until yield(records) || cl_clock > deadline
      raise "timed out after #{seconds}s waiting for #{what}; got #{records.size} records (#{records.map(&:value).first(5)}...)" unless yield(records)
      records
    end

    def self.recreate_test(title, **options)
      it title do
        run_topic_recreate(**options)
      end
    end

    def run_topic_recreate(fetch_sessions:, b_count:, group: false)
      topic = cl_unique("cl-topic-id")
      ClFetchLog.install
      ClFetchLog.clear
      Sync do
        admin = IT::Admin.new(bootstrap_servers: CL_BOOTSTRAP)
        cl_admin_create(admin, topic)
        id_before = cl_topic(topic).topic_id
        cl_produce(topic, Array.new(A_COUNT) {|i| "a-#{i}"})
        options = {fetch_sessions: fetch_sessions, auto_offset_reset: :earliest, fetch_max_wait: 0.3}
        options.merge!(group_id: cl_unique("g"), enable_auto_commit: true) if group
        consumer = cl_consumer(**options)
        group ? consumer.subscribe([topic]) : consumer.assign([TP[topic, 0]])
        first = cl_poll_until(consumer, "the first #{A_COUNT} records") {|r| r.size >= A_COUNT}
        expect(first.map(&:value)).to be == Array.new(A_COUNT) {|i| "a-#{i}"}

        admin.delete_topic(topic)
        cl_admin_create(admin, topic)
        id_after = cl_topic(topic).topic_id
        expect(id_after).not.to be == id_before
        started = cl_clock
        cl_produce(topic, Array.new(b_count) {|i| "b-#{i}"})
        second = cl_poll_until(consumer, "the #{b_count} records of the new topic") {|r| r.count {|x| x.value.start_with?("b-")} >= b_count}
        took = cl_clock - started
        ids = ClFetchLog.entries.flat_map(&:last).uniq
        puts "  fetch_sessions=#{fetch_sessions} group=#{group}: new topic read after #{took.round(2)}s; Fetch topic ids used: " \
          "#{ids.size}; incremental Fetches #{ClFetchLog.incremental.size}, full #{ClFetchLog.full.size}"
        # Only the new topic's records, each once and in order: nothing stale from the old topic after the switch.
        expect(second.map(&:value)).to be == Array.new(b_count) {|i| "b-#{i}"}
        expect(ids).to be(:include?, id_after)
        expect(ClFetchLog.incremental.size).to be > 0 if fetch_sessions
        expect(ClFetchLog.incremental.size).to be == 0 unless fetch_sessions
        # And it goes on: one more batch arrives.
        cl_produce(topic, ["c-0"])
        more = cl_poll_until(consumer, "a record after the switch", seconds: 30) {|r| r.any?}
        expect(more.map(&:value)).to be == ["c-0"]
        consumer.close
        admin.close
      end
    end

    recreate_test "reads a shorter new topic from its start (assign, fetch sessions on)", fetch_sessions: true, b_count: SHORT
    recreate_test "reads a shorter new topic from its start (assign, fetch sessions off)", fetch_sessions: false, b_count: SHORT
    recreate_test "reads a longer new topic from its start (assign, fetch sessions on)", fetch_sessions: true, b_count: LONG
    recreate_test "reads a longer new topic from its start (assign, fetch sessions off)", fetch_sessions: false, b_count: LONG
    recreate_test "reads a shorter new topic from its start (subscribe, fetch sessions on)", fetch_sessions: true, b_count: SHORT, group: true
    recreate_test "reads a longer new topic from its start (subscribe, fetch sessions on)", fetch_sessions: true, b_count: LONG, group: true
  end
end
