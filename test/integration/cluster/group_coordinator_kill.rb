# frozen_string_literal: true

# The broker that is the group coordinator is KILLED (docker kill: the process dies, connections break with no goodbye)
# in the middle of a rebalance and in the middle of a stream of offset commits, on a real three-broker cluster (the
# offsets topic has three replicas, so another broker becomes the coordinator and loads the group from it). The members
# have to find the new coordinator, rejoin and converge on a complete, disjoint assignment, and every commit that was
# acknowledged before or after the kill must still be there. Inert unless KAFKA_CLUSTER is set; needs
# test/integration/cluster/docker-compose.yml.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  GC_TOPIC_PARTITIONS = 6 unless defined?(GC_TOPIC_PARTITIONS)

  # The node id of the group coordinator of `group` (FindCoordinator, key type 0), once the offsets topic exists.
  def cl_group_coordinator(group, avoid: nil)
    cl_wait("a group coordinator for #{group}", seconds: 120, every: 1) do
      Sync do
        cluster = IT::Cluster.new(bootstrap_servers: CL_BOOTSTRAP)
        begin
          cluster.refresh_metadata!
          request = IT_MESSAGES::FindCoordinatorRequest.new(key: group, key_type: 0)
          response = cluster.request(cluster.brokers.first.node_id, request, version: 3)
          node = response.node_id
          response.error_code.zero? && node >= 0 && node != avoid ? node : nil
        ensure
          cluster.close
        end
      end
    end
  end

  # docker kill in a thread (the reactor keeps serving the clients meanwhile); returns the thread.
  def cl_kill_async(node) = cl_async {cl_docker("kill", cl_container(node))}

  def cl_group_admin(&block) = Sync {IT::Admin.open(bootstrap_servers: CL_BOOTSTRAP, &block)}

  def cl_committed(group)
    cl_group_admin {|admin| admin.list_group_offsets(group).transform_values(&:offset)}
  end

  # Starts a fiber that polls the consumer and records every record as [partition, offset, value]; returns the task.
  def cl_poll_into(consumer, rows)
    Async::Task.current.async do
      loop {consumer.poll(timeout: 0.5).each {|r| rows << [r.partition, r.offset, r.value]}}
    rescue IT::ConsumerClosedError
      nil
    end
  end

  # Closes consumers (inside a reactor); a failure to leave a group whose coordinator is gone is not what the tests look at.
  def cl_close_quietly(*consumers)
    consumers.compact.each do |consumer|
      consumer.close
    rescue StandardError
      nil
    end
  end

  describe "Consumer group on a three-broker cluster" do
    it "converges when the group coordinator is killed in the middle of a rebalance (a member joining) and keeps its commits" do
      topic = cl_create_topic("cl-gc-rebalance", partitions: GC_TOPIC_PARTITIONS)
      group = cl_unique("cl-gc-g")
      one = two = nil
      begin
        victim = cl_group_coordinator(group)
        puts "  group coordinator of #{group} is node #{victim}"
        Sync do
          poll_one = poll_two = nil
          begin
            options = {group_id: group, auto_offset_reset: :earliest, session_timeout: 20, heartbeat_interval: 1,
                       rebalance_timeout: 60, api_timeout: 60}
            hold = false
            in_revoke = false
            rows_one = []
            rows_two = []
            one = cl_consumer(client_id: "gc-1", **options)
            two = cl_consumer(client_id: "gc-2", **options)
            # The first member's revoke callback runs when the second one joins and holds the rebalance open: the group is
            # then in PreparingRebalance with a JoinGroup pending at the coordinator, which is when it is killed.
            one.subscribe([topic], on_revoked: ->(_partitions) do
              if hold
                in_revoke = true
                sleep 0.05 while hold
              end
            end)
            poll_one = cl_poll_into(one, rows_one)
            cl_wait("the first member to own every partition", seconds: 60) {one.assignment.size == GC_TOPIC_PARTITIONS}
            hold = true
            two.subscribe([topic])
            poll_two = cl_poll_into(two, rows_two)
            cl_wait("the rebalance to reach the first member", seconds: 60) {in_revoke}
            killer = cl_kill_async(victim)
            sleep 0.05 while killer.alive?
            killer.join
            puts "  killed #{cl_container(victim)} while the first member was in on_revoked with the second member's join pending"
            sleep 1.5 # both members talk to a dead coordinator for a moment
            started = cl_clock
            hold = false

            cl_wait("two stable members with a complete, disjoint assignment", seconds: 150) do
              first = one.assignment
              second = two.assignment
              one.group_state == :stable && two.group_state == :stable && (first & second).empty? &&
                (first + second).map(&:partition).sort == (0...GC_TOPIC_PARTITIONS).to_a && !first.empty? && !second.empty?
            end
            converged = cl_clock - started
            coordinator = cl_group_coordinator(group, avoid: victim)
            description = cl_wait("the new coordinator to describe a stable group of two", seconds: 90) do
              d = cl_group_admin {|admin| admin.describe_group(group)}
              d if d.state == "Stable" && d.members.size == 2
            end
            expect(description.members.map(&:client_id).sort).to be == %w[gc-1 gc-2]
            puts "  converged #{converged.round(2)} s after the callback returned; new coordinator is node #{coordinator}"
            expect(coordinator).not.to be == victim

            # records produced now are read exactly once by the two members, and their commits land on the new coordinator
            produced = Sync do
              producer = cl_producer(acks: :all)
              handles = producer.produce_many(topic, 600.times.map {|i| {value: "v#{i}", partition: i % GC_TOPIC_PARTITIONS}})
              producer.flush(timeout: 90)
              producer.close
              handles.each {|h| h.wait(timeout: 1)}
              600
            end
            cl_wait("every record to be read", seconds: 90) {rows_one.size + rows_two.size >= produced}
            expect(rows_one.size + rows_two.size).to be == produced
            expect((rows_one + rows_two).map(&:last).sort).to be == produced.times.map {|i| "v#{i}"}.sort
            expect((rows_one.map {|p, _, _| p} & rows_two.map {|p, _, _| p}).empty?).to be == true
            one.commit
            two.commit
            expect(cl_committed(group).values.sum).to be == produced
            [poll_one, poll_two].each(&:stop)
          ensure
            [poll_one, poll_two].compact.each(&:stop)
            cl_close_quietly(one, two)
          end
        end
      ensure
        cl_restore(topic, partitions: GC_TOPIC_PARTITIONS)
      end
    end

    it "keeps every acknowledged commit and finds the new coordinator when it is killed in the middle of a stream of commits" do
      topic = cl_create_topic("cl-gc-commit", partitions: 3)
      group = cl_unique("cl-gc-g")
      consumer = nil
      begin
        victim = cl_group_coordinator(group)
        puts "  group coordinator of #{group} is node #{victim}"
        total = 6000
        Sync do
          producer = cl_producer(acks: :all)
          handles = producer.produce_many(topic, total.times.map {|i| {value: "v#{i}", partition: i % 3}})
          producer.flush(timeout: 90)
          producer.close
          handles.each {|h| h.wait(timeout: 1)}

          ClRequestLog.install
          consumer = cl_consumer(group_id: group, client_id: "gc-commit", auto_offset_reset: :earliest, enable_auto_commit: false,
            session_timeout: 20, heartbeat_interval: 1, rebalance_timeout: 60, api_timeout: 60)
          consumer.subscribe([topic])
          acked = Hash.new(-1) # TopicPartition => highest offset whose commit was acknowledged
          acked_total = 0
          acked_after_kill = 0
          errors = Hash.new(0)
          slowest = 0.0
          seen = Hash.new(0)
          killer = nil
          killed_at = nil
          finds_at_kill = nil
          deadline = cl_clock + 150
          loop do
            raise "no recovery within 150 s (acknowledged #{acked_total}, after the kill #{acked_after_kill}, errors #{errors})" if cl_clock > deadline
            records = consumer.poll(timeout: 0.5, max_records: 10)
            next if records.empty?
            records.each {|r| seen[[r.partition, r.offset]] += 1}
            started = cl_clock
            begin
              consumer.commit(records).each {|tp, next_offset| acked[tp] = [acked[tp], next_offset].max}
              acked_total += 1
              acked_after_kill += 1 if killed_at
            rescue IT::Error => e
              errors[e.class.name] += 1
            end
            slowest = [slowest, cl_clock - started].max
            if killer.nil? && acked_total >= 20
              finds_at_kill = ClRequestLog.count("FindCoordinatorRequest")
              killed_at = cl_clock
              killer = cl_kill_async(victim)
            end
            break if killed_at && acked_after_kill >= 40 && cl_clock - killed_at > 3
            sleep 0.005
          end
          killer.join
          recovered = cl_clock - killed_at
          expect(ClRequestLog.count("FindCoordinatorRequest")).to be > finds_at_kill # it looked the coordinator up again
          coordinator = cl_group_coordinator(group, avoid: victim)
          expect(coordinator).not.to be == victim
          committed = cl_committed(group)
          acked.each do |tp, offset|
            expect(committed[tp]).not.to be_nil
            expect(committed[tp]).to be >= offset # nothing acknowledged is lost
          end
          expect(consumer.group_state).to be == :stable
          # the failover was felt by the commit path: some commit had to wait for the new coordinator
          expect(slowest).to be > 0.3
          duplicates = seen.values.count {|n| n > 1}
          puts "  #{acked_total} commits acknowledged (#{acked_after_kill} after the kill, commit errors #{errors.inspect}, slowest commit #{slowest.round(2)} s), " \
            "#{duplicates} records delivered twice (after a commit failed with a rebalance), new coordinator node #{coordinator}, " \
            "#{recovered.round(1)} s from the kill to the end of the run; committed #{committed.transform_keys(&:to_s).inspect}"
          expect(committed.values.sum).to be >= acked.values.sum
        end
      ensure
        Sync {cl_close_quietly(consumer)}
        cl_restore(topic, partitions: 3)
      end
    end
  end
end
