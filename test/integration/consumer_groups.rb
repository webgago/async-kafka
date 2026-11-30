# frozen_string_literal: true

# Consumer group integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see broker.rb).
#
# They compare with the broker's own tools (kafka-consumer-groups.sh, kafka-console-consumer.sh), which run inside
# the broker's Docker container, so they need KAFKA_CONTAINER (`rake test:integration` finds the compose one).
# The broker should have group.min.session.timeout.ms <= 1000 and group.initial.rebalance.delay.ms 0. The test that
# restarts the broker only runs with KAFKA_RESTART_TEST=1.
require "open3"
require "tempfile"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"] && ENV["KAFKA_CONTAINER"]

  IG_CONTAINER = ENV.fetch("KAFKA_CONTAINER")
  IG_CLI = "/opt/kafka/bin"

  def ig_cli(tool, *args, allow_failure: false)
    out, err, status = Open3.capture3("docker", "exec", IG_CONTAINER, "#{IG_CLI}/#{tool}", *args)
    raise "#{tool} failed (#{status.exitstatus}): #{err}" unless status.success? || allow_failure
    out
  end

  def ig_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  def ig_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  def ig_until(seconds = 30)
    deadline = ig_clock + seconds
    until (result = yield)
      return result if ig_clock > deadline
      sleep 0.05
    end
    result
  end

  # `docker restart` returns when the container started, long before the broker answers: wait until it does.
  def ig_wait_ready(seconds = 90)
    deadline = ig_clock + seconds
    loop do
      out, _err, status = Open3.capture3("docker", "exec", IG_CONTAINER, "#{IG_CLI}/kafka-consumer-groups.sh",
        "--bootstrap-server", "localhost:9092", "--list")
      return out if status.success?
      raise "broker not ready after #{seconds}s" if ig_clock > deadline
      sleep 1
    end
  end

  def ig_topic(prefix, partitions)
    ig_wait_ready
    name = ig_unique(prefix)
    ig_cli("kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--topic", name,
      "--partitions", partitions.to_s, "--replication-factor", "1")
    name
  end

  # A topic with exactly this name (ig_topic appends a unique suffix), for tests that match topic names.
  def ig_named_topic(name, partitions)
    ig_wait_ready
    ig_cli("kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--topic", name,
      "--partitions", partitions.to_s, "--replication-factor", "1")
    name
  end

  # Produces `count` records with our Producer: "<index>" values, keys spread over the partitions.
  def ig_produce(topic, count, from: 0)
    Sync do
      producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
      handles = Array.new(count) {|i| producer.produce(topic, "v#{from + i}", key: "k#{from + i}")}
      producer.flush
      handles.each {|h| h.wait(timeout: 30)}
      producer.close
    end
  end

  # [{consumer_id:, instance:, client:, assignment: [TopicPartition, ...]}, ...] from the group tool.
  def ig_members(group)
    out = ig_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      "--members", "--verbose", allow_failure: true)
    lines = out.lines(chomp: true).reject(&:empty?)
    header = lines.shift&.split || []
    # Kafka 4.0 prints CURRENT-ASSIGNMENT ("topic:0,1;..."); 3.x prints ASSIGNMENT without topic names ("(0,1)"),
    # so there the partitions come from the per-partition rows of the plain --describe.
    by_member = header.include?("CURRENT-ASSIGNMENT") ? nil : ig_assignments_by_member(group)
    lines.map do |line|
      row = header.zip(line.split).to_h
      assignment = if by_member
        by_member.fetch(row["CONSUMER-ID"], [])
      else
        row["CURRENT-ASSIGNMENT"].to_s.split(";").flat_map do |entry|
          topic, parts = entry.split(":")
          parts.to_s.split(",").map {|p| IT::TopicPartition[topic, p.to_i]}
        end
      end
      {consumer_id: row["CONSUMER-ID"], instance: row["GROUP-INSTANCE-ID"], client: row["CLIENT-ID"],
       assignment: assignment}
    end
  end

  def ig_assignments_by_member(group)
    out = ig_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      allow_failure: true)
    lines = out.lines(chomp: true).reject(&:empty?)
    header = lines.shift&.split || []
    lines.each_with_object({}) do |line, by_member|
      row = header.zip(line.split).to_h
      next unless row["CONSUMER-ID"] && row["PARTITION"]
      (by_member[row["CONSUMER-ID"]] ||= []) << IT::TopicPartition[row["TOPIC"], row["PARTITION"].to_i]
    end
  end

  # {TopicPartition => {current:, end:, lag:}} from the group tool.
  def ig_offsets(group)
    out = ig_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      allow_failure: true)
    lines = out.lines(chomp: true).reject(&:empty?)
    header = lines.shift&.split || []
    lines.to_h do |line|
      row = header.zip(line.split).to_h
      [IT::TopicPartition[row["TOPIC"], row["PARTITION"].to_i], {current: row["CURRENT-OFFSET"].to_i, end: row["LOG-END-OFFSET"].to_i,
        lag: row["LAG"].to_i}]
    end
  end

  def ig_state(group)
    out = ig_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      "--state", allow_failure: true)
    # The last three columns are ASSIGNMENT-STRATEGY, STATE and #MEMBERS. The first ones run together when the group
    # name fills its column ("name host:port  (id)"), so only the end of the row is parsed.
    row = out.lines(chomp: true).reject(&:empty?).last.to_s
    match = row.match(/(\S+)\s+(\S+)\s+(\d+)\s*\z/) or return {}
    {"ASSIGNMENT-STRATEGY" => match[1], "STATE" => match[2], "#MEMBERS" => match[3]}
  end

  def ig_consumer(group, client, **options)
    IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: client, auto_offset_reset: :earliest,
      **options)
  end

  # Polls in the background until `stop` is set; every record goes to `seen` ([topic, partition, offset] => times).
  def ig_run_consumer(task, consumer, seen, stop)
    task.async do
      until stop.call
        consumer.poll(timeout: 0.2).each do |r|
          key = [r.topic, r.partition, r.offset]
          seen[key] = seen.fetch(key, 0) + 1
        end
      end
    rescue IT::ConsumerClosedError
      nil
    end
  end

  def ig_stable(consumers, partitions, seconds: 30)
    ig_until(seconds) do
      consumers.all? {|c| c.group_state == :stable} && consumers.map(&:generation).uniq.size == 1 &&
        consumers.sum {|c| c.assignment.size} == partitions
    end
  end

  describe "Consumer groups against a real broker (#{IT_BOOTSTRAP})" do
    it "splits six partitions between three members: disjoint, complete, equal to the group tool's view, exactly once" do
      topic = ig_topic("m6b-three", 6)
      group = ig_unique("m6b-g3")
      ig_produce(topic, 600)
      Sync do |task|
        consumers = %w[a b c].map {|n| ig_consumer(group, "m6b-#{n}", enable_auto_commit: false)}
        seen = {}
        consumers.each {|c| c.subscribe([topic])}
        consumers.each {|c| ig_run_consumer(task, c, seen, -> {seen.size >= 600})}
        expect(ig_until(60) {seen.size == 600}).to be == true
        expect(ig_stable(consumers, 6)).to be == true
        all = consumers.flat_map(&:assignment)
        expect(all.sort).to be == Array.new(6) {|i| IT::TopicPartition[topic, i]}
        expect(consumers.map {|c| c.assignment.size}).to be == [2, 2, 2]
        expect(consumers.count(&:group_leader?)).to be == 1
        expect(seen.values.uniq).to be == [1]
        consumers.each {|c| c.commit}
        # the group tool agrees on who owns what
        members = ig_members(group)
        expect(members.size).to be == 3
        consumers.each do |c|
          theirs = members.find {|m| m[:consumer_id] == c.member_id}
          expect(theirs).not.to be_nil
          expect(theirs[:assignment].sort).to be == c.assignment.sort
          expect(theirs[:client]).to be(:start_with?, "m6b-")
        end
        state = ig_state(group)
        expect(state["STATE"]).to be == "Stable"
        expect(state["ASSIGNMENT-STRATEGY"]).to be == "range"
        offsets = ig_offsets(group)
        expect(offsets.size).to be == 6
        expect(offsets.values.map {|o| o[:lag]}).to be == [0] * 6
        expect(offsets.values.sum {|o| o[:current]}).to be == 600
        consumers.each(&:close)
        expect(ig_until(10) {ig_members(group).empty?}).to be == true
      end
    end

    it "rebalances when a fourth member joins and one leaves: complete and disjoint, nothing lost or repeated" do
      topic = ig_topic("m6b-reb", 6)
      group = ig_unique("m6b-greb")
      ig_produce(topic, 300)
      Sync do |task|
        seen = {}
        stop = false
        consumers = %w[a b c].map {|n| ig_consumer(group, "m6b-#{n}", auto_commit_interval: 0.5)}
        consumers.each {|c| c.subscribe([topic])}
        consumers.each {|c| ig_run_consumer(task, c, seen, -> {stop})}
        expect(ig_until(60) {seen.size == 300}).to be == true
        expect(ig_stable(consumers, 6)).to be == true
        generation = consumers.first.generation

        fourth = ig_consumer(group, "m6b-d", auto_commit_interval: 0.5)
        fourth.subscribe([topic])
        ig_run_consumer(task, fourth, seen, -> {stop})
        everyone = consumers + [fourth]
        expect(ig_stable(everyone, 6)).to be == true
        expect(everyone.first.generation).to be > generation
        expect(everyone.flat_map(&:assignment).sort).to be == Array.new(6) {|i| IT::TopicPartition[topic, i]}
        expect(everyone.map {|c| c.assignment.size}.sort).to be == [1, 1, 2, 2]
        ig_produce(topic, 300, from: 300)

        leaving = consumers.last
        leaving.close
        remaining = everyone - [leaving]
        expect(ig_stable(remaining, 6)).to be == true
        expect(remaining.flat_map(&:assignment).sort).to be == Array.new(6) {|i| IT::TopicPartition[topic, i]}
        ig_produce(topic, 300, from: 600)

        expect(ig_until(60) {seen.size == 900}).to be == true
        stop = true
        # commit-on-revoke happens before the rejoin, so a rebalance without failures repeats nothing
        expect(seen.values.uniq).to be == [1]
        expect(seen.keys.group_by {|t, p, _| [t, p]}.transform_values(&:size).values.sum).to be == 900
        remaining.each(&:close)
      end
    end

    it "shares a group with the Java console consumer in both directions (Java leader, then our leader)" do
      [:java_first, :ours_first].each do |order|
        topic = ig_topic("m6b-java", 6)
        group = ig_unique("m6b-gj")
        java_out = Tempfile.new("java-console")
        java = nil
        start_java = lambda do
          java = Process.spawn("docker", "exec", IG_CONTAINER, "#{IG_CLI}/kafka-console-consumer.sh",
            "--bootstrap-server", "localhost:9092", "--topic", topic, "--group", group, "--timeout-ms", "25000",
            "--property", "print.partition=true", "--property", "print.offset=true",
            out: java_out.path, err: File::NULL)
        end
        Sync do |task|
          ours = ig_consumer(group, "m6b-ours", auto_offset_reset: :earliest)
          seen = {}
          if order == :java_first
            start_java.call
            expect(ig_until(30) {ig_members(group).size == 1}).to be == true
            ours.subscribe([topic])
          else
            ours.subscribe([topic])
            ig_run_consumer(task, ours, seen, -> {false}) # keeps polling; closed below
            expect(ig_until(30) {ours.group_state == :stable}).to be == true
            start_java.call
          end
          ig_run_consumer(task, ours, seen, -> {false}) if order == :java_first
          expect(ig_until(40) {ours.group_state == :stable && ig_members(group).size == 2 && ours.assignment.size.between?(1, 5)}).to be == true
          members = ig_members(group)
          expect(members.flat_map {|m| m[:assignment]}.sort).to be == Array.new(6) {|i| IT::TopicPartition[topic, i]}
          expect(members.flat_map {|m| m[:assignment]}.uniq.size).to be == 6
          mine = members.find {|m| m[:consumer_id] == ours.member_id}
          expect(mine[:assignment].sort).to be == ours.assignment.sort
          theirs = members.find {|m| m[:consumer_id] != ours.member_id}
          expect(theirs[:client]).to be(:start_with?, "console-consumer")
          # range assignor over the two member ids, computed with our implementation of Kafka's algorithm
          expected = IT::Consumer::Assignors::Range.new.assign(
            members.map {|m| IT::Consumer::Assignors::Member.new(member_id: m[:consumer_id], topics: [topic])},
            {topic => 6}
          )
          members.each {|m| expect(m[:assignment].sort).to be == expected.fetch(m[:consumer_id]).sort}
          expect(ig_state(group)["ASSIGNMENT-STRATEGY"]).to be == "range"
          # both keep working: records produced now reach one of them each, exactly once
          ig_produce(topic, 60)
          # every check counts all rows written so far (java_out.read would continue where the last check stopped)
          expect(ig_until(30) {seen.size + File.read(java_out.path).lines.grep(/Partition:/).size >= 60}).to be == true
          java_rows = File.read(java_out.path).lines.grep(/Partition:/).map {|l| l.split("\t").first(2).join(":")}
          expect(java_rows.size + seen.size).to be == 60
          expect(java_rows.uniq.size).to be == java_rows.size
          ours.close
        ensure
          Process.kill("TERM", java) if java
          Process.wait(java) if java
          java_out.close!
        end
      end
    end

    it "commits what the group tool shows, resumes from it, and committed() agrees" do
      topic = ig_topic("m6b-commit", 3)
      group = ig_unique("m6b-gc")
      ig_produce(topic, 90)
      Sync do
        consumer = ig_consumer(group, "m6b-c1", enable_auto_commit: false)
        consumer.subscribe([topic])
        records = []
        deadline = ig_clock + 30
        records.concat(consumer.poll(timeout: 1.0, max_records: 20)) while records.size < 40 && ig_clock < deadline
        positions = consumer.positions
        stored = consumer.commit
        expect(stored).to be == positions.select {|tp, offset| offset.positive?}
        offsets = ig_offsets(group)
        positions.each {|tp, offset| expect(offsets.dig(tp, :current)).to be == offset}
        expect(consumer.committed(Array.new(3) {|i| IT::TopicPartition[topic, i]})).to be == positions.to_h {|tp, o| [tp, o]}.transform_values {|o| o.zero? ? nil : o}.then {|h| Array.new(3) {|i| [IT::TopicPartition[topic, i], h[IT::TopicPartition[topic, i]]]}.to_h}
        # an explicit (older) offset is stored as given: "next offset to read"
        first_tp = positions.keys.first
        consumer.commit({first_tp => 1})
        expect(ig_offsets(group).dig(first_tp, :current)).to be == 1
        consumer.commit({first_tp => positions.fetch(first_tp)})
        consumer.close

        again = ig_consumer(group, "m6b-c2", enable_auto_commit: false)
        again.subscribe([topic])
        resumed = []
        deadline = ig_clock + 30
        resumed.concat(again.poll(timeout: 1.0)) while resumed.size < 90 - positions.values.sum && ig_clock < deadline
        expect(resumed.size).to be == 90 - positions.values.sum
        resumed.group_by(&:partition).each {|p, rs| expect(rs.first.offset).to be == positions.fetch(IT::TopicPartition[topic, p], 0)}
        again.close
      end
    end

    it "commits and reads offsets with manual assignment and a group id" do
      topic = ig_topic("m6b-manual", 1)
      group = ig_unique("m6b-gm")
      ig_produce(topic, 10)
      Sync do
        consumer = ig_consumer(group, "m6b-m", enable_auto_commit: false)
        consumer.assign([IT::TopicPartition[topic, 0]])
        records = []
        records.concat(consumer.poll(timeout: 1.0)) while records.size < 10
        expect(consumer.generation).to be == -1
        expect(consumer.commit).to be == {IT::TopicPartition[topic, 0] => 10}
        expect(consumer.committed([IT::TopicPartition[topic, 0]])).to be == {IT::TopicPartition[topic, 0] => 10}
        expect(ig_offsets(group).dig(IT::TopicPartition[topic, 0], :current)).to be == 10
        consumer.close
      end
    end

    it "keeps generation and assignment when a static member restarts within the session timeout" do
      topic = ig_topic("m6b-static", 6)
      group = ig_unique("m6b-gs")
      Sync do |task|
        options = {session_timeout: 30, heartbeat_interval: 1}
        members = %w[one two three].map {|n| ig_consumer(group, "m6b-#{n}", group_instance_id: "#{group}-#{n}", **options)}
        members.each {|c| c.subscribe([topic])}
        pollers = members.map {|c| task.async {loop {c.poll(timeout: 0.2)}}}
        expect(ig_stable(members, 6)).to be == true
        generation = members.first.generation
        follower = members.find {|c| !c.group_leader?}
        index = members.index(follower)
        before = follower.assignment.sort
        before_id = follower.member_id
        pollers[index].stop
        follower.close # static: no LeaveGroup
        tool_before = ig_members(group).find {|m| m[:instance] == "#{group}-#{%w[one two three][index]}"}
        expect(tool_before).not.to be_nil # still a member according to the broker
        restarted = ig_consumer(group, "m6b-restarted", group_instance_id: "#{group}-#{%w[one two three][index]}", **options)
        restarted.subscribe([topic])
        poller = task.async {loop {restarted.poll(timeout: 0.2)}}
        expect(ig_until(30) {restarted.group_state == :stable && !restarted.assignment.empty?}).to be == true
        expect(restarted.generation).to be == generation
        expect(restarted.assignment.sort).to be == before
        expect(restarted.member_id).not.to be == before_id
        others = members - [follower]
        sleep 1
        expect(others.map(&:generation).uniq).to be == [generation]
        expect(others.all? {|c| c.group_state == :stable}).to be == true
        tool_after = ig_members(group).find {|m| m[:instance] == "#{group}-#{%w[one two three][index]}"}
        expect(tool_after[:assignment].sort).to be == before
        poller.stop
        pollers.each(&:stop)
        (others + [restarted]).each(&:close)
      end
    end

    it "keeps the session alive while the handler sleeps for much longer than the session timeout" do
      topic = ig_topic("m6b-slow", 1)
      group = ig_unique("m6b-gh")
      ig_produce(topic, 5)
      Sync do
        consumer = ig_consumer(group, "m6b-slow", session_timeout: 6, heartbeat_interval: 1, max_poll_interval: nil)
        consumer.subscribe([topic])
        records = []
        records.concat(consumer.poll(timeout: 1.0)) while records.empty?
        generation = consumer.generation
        member_id = consumer.member_id
        assignment = consumer.assignment
        sleep 15 # the handler; no poll for 2.5 session timeouts
        expect(consumer.generation).to be == generation
        expect(consumer.member_id).to be == member_id
        expect(consumer.group_state).to be == :stable
        expect(consumer.assignment).to be == assignment
        members = ig_members(group)
        expect(members.map {|m| m[:consumer_id]}).to be == [member_id]
        expect(ig_state(group)["STATE"]).to be == "Stable"
        consumer.close
      end
    end

    it "hands a dead member's partitions to the others after the session timeout" do
      topic = ig_topic("m6b-dead", 4)
      group = ig_unique("m6b-gd")
      Sync do |task|
        survivor = ig_consumer(group, "m6b-survivor", session_timeout: 4, heartbeat_interval: 1)
        survivor.subscribe([topic])
        survivor_poller = task.async {loop {survivor.poll(timeout: 0.2)}}
        doomed = nil
        victim = task.async do
          doomed = ig_consumer(group, "m6b-doomed", session_timeout: 4, heartbeat_interval: 1)
          doomed.subscribe([topic])
          loop {doomed.poll(timeout: 0.2)}
        end
        expect(ig_until(30) {survivor.group_state == :stable && survivor.assignment.size == 2 && doomed&.assignment&.size == 2}).to be == true
        victim.stop # no LeaveGroup, no heartbeat
        died_at = ig_clock
        expect(ig_until(30) {survivor.group_state == :stable && survivor.assignment.size == 4}).to be == true
        recovery = ig_clock - died_at
        puts "abrupt death recovered in #{recovery.round(2)}s (session_timeout 4s)"
        expect(recovery).to be < 4 + 6
        expect(recovery).to be > 1
        expect(ig_members(group).size).to be == 1
        survivor_poller.stop
        survivor.close
      end
    end

    it "picks up a topic that matches a subscribed pattern after it was created, and ignores the ones that do not" do
      prefix = ig_unique("pat")
      first = ig_named_topic("#{prefix}-a", 1)
      group = ig_unique("pat-g")
      Sync do |task|
        consumer = ig_consumer(group, "pat-c", metadata_max_age: 2)
        consumer.subscribe([/#{Regexp.escape(prefix)}-[a-z]+/])
        seen = {}
        ig_run_consumer(task, consumer, seen, -> {false})
        expect(ig_until(30) {consumer.group_state == :stable && consumer.assignment == [IT::TopicPartition[first, 0]]}).to be == true
        generation = consumer.generation

        later = ig_named_topic("#{prefix}-b", 2)
        ignored = ig_named_topic("other-#{prefix}", 1) # the pattern must match the whole name
        suffixed = ig_named_topic("#{prefix}-c1", 1) # [a-z]+ does not match "c1"
        ig_produce(ignored, 5)
        ig_produce(suffixed, 5)
        expect(ig_until(40) {consumer.assignment.size == 3 && consumer.assignment.map(&:topic).uniq.sort == [first, later].sort}).to be == true
        expect(consumer.generation).to be > generation
        ig_produce(later, 10)
        expect(ig_until(30) {seen.keys.count {|t, _, _| t == later} == 10}).to be == true
        expect(seen.keys.map(&:first).uniq).to be == [later]
        expect(ig_until(10) {ig_members(group).flat_map {|m| m[:assignment]}.sort == consumer.assignment.sort}).to be == true
        consumer.close
      end
    end

    it "leaves the group at once with close(reason:) over LeaveGroup v5, and the broker logs the reason" do
      topic = ig_topic("m6b-reason", 2)
      group = ig_unique("m6b-greason")
      reason = "async-kafka integration test #{group}"
      started = Time.now - 1
      Sync do |task|
        consumers = %w[a b].map {|n| ig_consumer(group, "m6b-reason-#{n}")}
        consumers.each {|c| c.subscribe([topic])}
        pollers = consumers.map {|c| task.async {loop {c.poll(timeout: 0.2)}}}
        expect(ig_stable(consumers, 2)).to be == true
        expect(ig_members(group).size).to be == 2
        pollers.each(&:stop)

        leaving, staying = consumers
        left_at = ig_clock
        leaving.close(reason: reason)
        expect(leaving.closed?).to be == true
        expect(ig_until(10) {ig_members(group).size == 1}).to be == true
        expect(ig_clock - left_at).to be < 5 # far below the 45 s session timeout
        staying.close(reason: "#{reason} (last)")
        expect(ig_until(10) {ig_members(group).empty?}).to be == true
        expect(ig_state(group)["STATE"]).to be == "Empty"
      end
      logs, = Open3.capture2e("docker", "logs", "--since", started.utc.strftime("%Y-%m-%dT%H:%M:%SZ"), IG_CONTAINER)
      lines = logs.lines.select {|l| l.include?("LeaveGroup") && l.include?("client reason") && l.include?(group)}
      warn "broker log: #{lines.map(&:strip).inspect}"
      expect(lines.any? {|l| l.include?("client reason: #{reason}") && !l.include?("(last)")}).to be == true
      expect(lines.any? {|l| l.include?("client reason: #{reason} (last)")}).to be == true
    end

    it "splits six partitions between two sticky members and keeps most of them where they are when a third joins" do
      topic = ig_topic("m6b-sticky", 6)
      group = ig_unique("m6b-gsticky")
      all = Array.new(6) {|i| IT::TopicPartition[topic, i]}
      Sync do |task|
        options = {partition_assignors: [:sticky]}
        pair = %w[a b].map {|n| ig_consumer(group, "m6b-st-#{n}", **options)}
        pair.each {|c| c.subscribe([topic])}
        pollers = pair.map {|c| task.async {loop {c.poll(timeout: 0.2)}}}
        expect(ig_stable(pair, 6)).to be == true
        expect(pair.map {|c| c.assignment.size}).to be == [3, 3]
        expect(pair.flat_map(&:assignment).sort).to be == all
        expect(ig_state(group)["ASSIGNMENT-STRATEGY"]).to be == "sticky"
        before = pair.map {|c| c.assignment.sort}
        generation = pair.first.generation

        third = ig_consumer(group, "m6b-st-c", **options)
        third.subscribe([topic])
        pollers << task.async {loop {third.poll(timeout: 0.2)}}
        everyone = pair + [third]
        expect(ig_stable(everyone, 6)).to be == true
        expect(pair.first.generation).to be > generation
        expect(everyone.map {|c| c.assignment.size}).to be == [2, 2, 2]
        expect(everyone.flat_map(&:assignment).sort).to be == all
        # sticky: the old members only gave partitions away, none moved between them
        pair.each_with_index {|c, i| expect(c.assignment - before[i]).to be == []}
        members = ig_members(group)
        everyone.each do |c|
          expect(members.find {|m| m[:consumer_id] == c.member_id}[:assignment].sort).to be == c.assignment.sort
        end
        pollers.each(&:stop)
        everyone.each(&:close)
        expect(ig_until(10) {ig_members(group).empty?}).to be == true
      end
    end

    it "shares a sticky group with the Java console consumer (StickyAssignor) in both directions" do
      [:java_first, :ours_first].each do |order|
        topic = ig_topic("m6b-stjava", 6)
        group = ig_unique("m6b-gstjava")
        java_out = Tempfile.new("java-sticky")
        java = nil
        start_java = lambda do
          java = Process.spawn("docker", "exec", IG_CONTAINER, "#{IG_CLI}/kafka-console-consumer.sh",
            "--bootstrap-server", "localhost:9092", "--topic", topic, "--group", group, "--timeout-ms", "40000",
            "--consumer-property", "partition.assignment.strategy=org.apache.kafka.clients.consumer.StickyAssignor",
            out: java_out.path, err: java_out.path)
        end
        Sync do |task|
          ours = ig_consumer(group, "m6b-stjava-ours", partition_assignors: [:sticky])
          seen = {}
          if order == :java_first
            start_java.call
            expect(ig_until(40) {ig_members(group).size == 1}).to be == true
            ours.subscribe([topic])
          else
            ours.subscribe([topic])
            ig_run_consumer(task, ours, seen, -> {false})
            expect(ig_until(30) {ours.group_state == :stable}).to be == true
            start_java.call
          end
          ig_run_consumer(task, ours, seen, -> {false}) if order == :java_first
          ok = ig_until(60) {ours.group_state == :stable && ig_members(group).size == 2 && ours.assignment.size == 3}
          warn "java output (#{order}): #{File.read(java_out.path).lines.last(5).join}" unless ok
          expect(ok).to be == true
          members = ig_members(group)
          expect(members.flat_map {|m| m[:assignment]}.sort).to be == Array.new(6) {|i| IT::TopicPartition[topic, i]}
          expect(members.map {|m| m[:assignment].size}).to be == [3, 3]
          expect(members.find {|m| m[:consumer_id] != ours.member_id}[:client]).to be(:start_with?, "console-consumer")
          expect(ig_state(group)["ASSIGNMENT-STRATEGY"]).to be == "sticky"
          # a second rebalance with the other side's user data in play: ours leaves, Java holds all six, a newcomer joins
          ours.close
          expect(ig_until(30) {(m = ig_members(group)).size == 1 && m.first[:assignment].size == 6}).to be == true
          again = ig_consumer(group, "m6b-stjava-again", partition_assignors: [:sticky])
          again.subscribe([topic])
          ig_run_consumer(task, again, seen, -> {false})
          expect(ig_until(60) {again.group_state == :stable && ig_members(group).size == 2 && again.assignment.size == 3}).to be == true
          members = ig_members(group)
          expect(members.map {|m| m[:assignment].size}).to be == [3, 3]
          expect(members.flat_map {|m| m[:assignment]}.sort).to be == Array.new(6) {|i| IT::TopicPartition[topic, i]}
          again.close
        ensure
          if java
            Process.kill("TERM", java) rescue nil
            Process.wait(java) rescue nil
          end
          java_out.close!
        end
      end
    end

    # KIP-848: Kafka 4.0 serves the protocol by default; a 3.x broker (or one with it switched off) does not
    # serve it (3.9 advertises ConsumerGroupHeartbeat but only answers it with `consumer` in
    # group.coordinator.rebalance.protocols, which is not its default); the test is skipped there.
    def ig_consumer_protocol?
      apis = ig_cli("kafka-broker-api-versions.sh", "--bootstrap-server", "localhost:9092", allow_failure: true)
      configs = ig_cli("kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--entity-type", "brokers",
        "--entity-name", "1", "--describe", "--all", allow_failure: true)
      apis.include?("ConsumerGroupHeartbeat(68)") && configs.match?(/group\.coordinator\.rebalance\.protocols=\S*consumer/)
    end

    it "shares a group on the consumer protocol (KIP-848) between two of our members and the Java console consumer, incrementally" do
      ig_wait_ready
      unless ig_consumer_protocol?
        warn "skipped: the broker does not serve ConsumerGroupHeartbeat"
        next
      end
      topic = ig_topic("kip848-java", 6)
      group = ig_unique("kip848-g")
      ig_produce(topic, 600)
      java_out = Tempfile.new("java-console")
      java = nil
      events = Hash.new {|h, k| h[k] = []}
      Sync do |task|
        seen = {}
        stop = false
        mine = %w[a b].map do |n|
          consumer = ig_consumer(group, "kip848-#{n}", group_protocol: :consumer, enable_auto_commit: false)
          consumer.subscribe([topic], on_assigned: ->(parts) {events[n] << [:assigned, parts.size]},
            on_revoked: ->(parts) {events[n] << [:revoked, parts.size]}, on_lost: ->(parts) {events[n] << [:lost, parts.size]})
          ig_run_consumer(task, consumer, seen, -> {stop})
          consumer
        end
        all = Array.new(6) {|i| IT::TopicPartition[topic, i]}
        expect(ig_until(60) {mine.all? {|c| c.group_state == :stable && c.assignment.size == 3}}).to be == true
        expect(ig_until(60) {seen.size == 600}).to be == true
        expect(mine.flat_map(&:assignment).sort).to be == all
        expect(mine.map(&:generation).uniq.size).to be == 1
        expect(mine.map {|c| c.generation}.first).to be > 0
        # the Java consumer joins on the same protocol: both of ours give up one partition each, nothing more
        java = Process.spawn("docker", "exec", IG_CONTAINER, "#{IG_CLI}/kafka-console-consumer.sh",
          "--bootstrap-server", "localhost:9092", "--topic", topic, "--group", group, "--timeout-ms", "60000",
          "--consumer-property", "group.protocol=consumer", "--property", "print.partition=true",
          "--property", "print.offset=true", out: java_out.path, err: File::NULL)
        ok = ig_until(60) {mine.all? {|c| c.group_state == :stable && c.assignment.size == 2} && ig_members(group).size == 3}
        warn "java output: #{File.read(java_out.path).lines.last(5).join}" unless ok
        expect(ok).to be == true
        members = ig_members(group)
        expect(members.map {|m| m[:assignment].size}).to be == [2, 2, 2]
        expect(members.flat_map {|m| m[:assignment]}.sort).to be == all
        mine.each do |c|
          theirs = members.find {|m| m[:consumer_id] == c.member_id}
          expect(theirs).not.to be_nil
          expect(theirs[:assignment].sort).to be == c.assignment.sort
        end
        expect(members.count {|m| m[:client].start_with?("console-consumer")}).to be == 1
        expect(ig_state(group)["STATE"]).to be == "Stable"
        # incremental: when the Java consumer arrived each of our members gave up exactly one partition (not all it
        # had), and nobody was fenced
        events.each_value do |list|
          expect(list.last).to be == [:revoked, 1]
          expect(list.none? {|e| e[0] == :lost}).to be == true
        end
        # records produced now reach exactly one member each
        before = seen.size
        ig_produce(topic, 60, from: 600)
        expect(ig_until(40) {(seen.size - before) + File.read(java_out.path).lines.grep(/Partition:/).size >= 60}).to be == true
        java_rows = File.read(java_out.path).lines.grep(/Partition:/).map {|l| l.split("\t").first(2).join(":")}
        expect((seen.size - before) + java_rows.size).to be == 60
        expect(java_rows.uniq.size).to be == java_rows.size
        # one of ours leaves: the other two keep their partitions and take the third's
        leaving = mine.last
        leaving.close
        remaining = mine.first
        expect(ig_until(60) {remaining.assignment.size == 3 && ig_members(group).size == 2}).to be == true
        stop = true
        remaining.close
      ensure
        if java
          Process.kill("TERM", java) rescue nil
          Process.wait(java) rescue nil
        end
        java_out.close!
      end
    end

    it "subscribes to a pattern on the consumer protocol (KIP-848): the broker resolves the regex, and describe_group shows it" do
      ig_wait_ready
      unless ig_consumer_protocol?
        warn "skipped: the broker does not serve ConsumerGroupHeartbeat"
        next
      end
      prefix = ig_unique("kip848pat")
      first = ig_named_topic("#{prefix}-a", 2)
      ignored = ig_named_topic("other-#{prefix}", 1) # the regex must match the whole name
      group = ig_unique("kip848pat-g")
      Sync do |task|
        consumer = ig_consumer(group, "kip848-pat", group_protocol: :consumer)
        consumer.subscribe([/#{Regexp.escape(prefix)}-[a-z]+/])
        seen = {}
        ig_run_consumer(task, consumer, seen, -> {false})
        expect(ig_until(60) {consumer.group_state == :stable && consumer.assignment.size == 2}).to be == true
        expect(consumer.assignment.map(&:topic).uniq).to be == [first]
        later = ig_named_topic("#{prefix}-b", 2)
        expect(ig_until(90) {consumer.assignment.size == 4 && consumer.assignment.map(&:topic).uniq.sort == [first, later].sort}).to be == true
        ig_produce(later, 10)
        ig_produce(ignored, 5)
        expect(ig_until(30) {seen.keys.count {|t, _, _| t == later} == 10}).to be == true
        expect(seen.keys.map(&:first).uniq).to be == [later]

        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          description = admin.describe_group(group)
          expect(description.group_protocol).to be == :consumer
          expect(description.protocol_type).to be == "consumer"
          expect(description.members.size).to be == 1
          member = description.members.first
          expect(member.member_id).to be == consumer.member_id
          expect(member.subscribed_topic_regex).to be == "^(?:(?:#{Regexp.escape(prefix)}-[a-z]+))$"
          expect(member.classic_member).to be == false
          expect(member.assignment).to be == consumer.assignment.sort_by {|tp| [tp.topic, tp.partition]}
          expect(member.target_assignment).to be == member.assignment
          expect(description.group_epoch).to be >= 1
          expect(admin.list_groups.find {|g| g.group_id == group}&.protocol_type).to be == "consumer"
        end
        consumer.close
      end
    end

    it "rebalances cooperatively (KIP-429): two members, a third joins, and the partitions they keep are never revoked" do
      topic = ig_topic("m6b-coop", 6)
      group = ig_unique("m6b-gcoop")
      all = Array.new(6) {|i| IT::TopicPartition[topic, i]}
      Sync do |task|
        options = {partition_assignors: [:cooperative_sticky]}
        revoked = Hash.new {|h, k| h[k] = []}
        assigned = Hash.new {|h, k| h[k] = []}
        join = lambda do |name|
          ig_consumer(group, "m6b-co-#{name}", **options).tap do |c|
            c.subscribe([topic], on_revoked: ->(parts) {revoked[name].concat(parts)},
              on_assigned: ->(parts) {assigned[name].concat(parts)})
          end
        end
        pair = %w[a b].map {|n| join.call(n)}
        pollers = pair.map {|c| task.async {loop {c.poll(timeout: 0.2)}}}
        expect(ig_stable(pair, 6)).to be == true
        expect(ig_state(group)["ASSIGNMENT-STRATEGY"]).to be == "cooperative-sticky"
        before = pair.map {|c| c.assignment.sort}
        expect(revoked).to be == {}

        third = join.call("c")
        pollers << task.async {loop {third.poll(timeout: 0.2)}}
        everyone = pair + [third]
        expect(ig_stable(everyone, 6)).to be == true
        expect(everyone.map {|c| c.assignment.size}).to be == [2, 2, 2]
        expect(everyone.flat_map(&:assignment).sort).to be == all
        # the old members only gave partitions away; each revoked exactly what it no longer holds, never a kept one
        %w[a b].each_with_index do |name, i|
          expect(pair[i].assignment - before[i]).to be == []
          expect(revoked[name].sort).to be == (before[i] - pair[i].assignment).sort
        end
        expect(revoked["c"]).to be == []
        members = ig_members(group)
        everyone.each do |c|
          expect(members.find {|m| m[:consumer_id] == c.member_id}[:assignment].sort).to be == c.assignment.sort
        end
        pollers.each(&:stop)
        everyone.each(&:close)
        expect(ig_until(10) {ig_members(group).empty?}).to be == true
      end
    end

    it "shares a cooperative group with the Java console consumer (CooperativeStickyAssignor): two of ours plus Java" do
      topic = ig_topic("m6b-cojava", 6)
      group = ig_unique("m6b-gcojava")
      all = Array.new(6) {|i| IT::TopicPartition[topic, i]}
      java_out = Tempfile.new("java-coop")
      java = nil
      Sync do |task|
        revoked = Hash.new {|h, k| h[k] = []}
        pair = %w[a b].map do |n|
          ig_consumer(group, "m6b-cj-#{n}", partition_assignors: [:cooperative_sticky]).tap do |c|
            c.subscribe([topic], on_revoked: ->(parts) {revoked[n].concat(parts)})
          end
        end
        seen = {}
        pair.each {|c| ig_run_consumer(task, c, seen, -> {false})}
        expect(ig_stable(pair, 6)).to be == true
        before = pair.map {|c| c.assignment.sort}
        java = Process.spawn("docker", "exec", IG_CONTAINER, "#{IG_CLI}/kafka-console-consumer.sh",
          "--bootstrap-server", "localhost:9092", "--topic", topic, "--group", group, "--timeout-ms", "60000",
          "--consumer-property", "partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor",
          out: java_out.path, err: java_out.path)
        ok = ig_until(60) {ig_members(group).size == 3 && pair.all? {|c| c.group_state == :stable && c.assignment.size == 2}}
        warn "java output: #{File.read(java_out.path).lines.last(5).join}" unless ok
        expect(ok).to be == true
        members = ig_members(group)
        expect(members.flat_map {|m| m[:assignment]}.sort).to be == all
        expect(members.map {|m| m[:assignment].size}).to be == [2, 2, 2]
        expect(members.find {|m| !pair.map(&:member_id).include?(m[:consumer_id])}[:client]).to be(:start_with?, "console-consumer")
        expect(ig_state(group)["ASSIGNMENT-STRATEGY"]).to be == "cooperative-sticky"
        # Java's assignor handled our owned partitions: ours kept most of what they had and revoked only what moved
        %w[a b].each_with_index do |name, i|
          expect(pair[i].assignment - before[i]).to be == []
          expect(revoked[name].sort).to be == (before[i] - pair[i].assignment).sort
        end
        # ours leaves, then Java and the remaining one share all six
        pair.first.close
        expect(ig_until(60) {(m = ig_members(group)).size == 2 && m.sum {|x| x[:assignment].size} == 6 && pair.last.assignment.size == 3}).to be == true
        pair.each(&:close)
      ensure
        if java
          Process.kill("TERM", java) rescue nil
          Process.wait(java) rescue nil
        end
        java_out.close!
      end
    end

    if ENV["KAFKA_RESTART_TEST"] == "1"
      it "recovers when the broker restarts in the middle of a run: nothing lost" do
        topic = ig_topic("m6b-restart", 3)
        group = ig_unique("m6b-gr")
        ig_produce(topic, 300)
        Sync do |task|
          seen = {}
          consumer = ig_consumer(group, "m6b-r", auto_commit_interval: 0.5, retry_backoff_max: 1)
          consumer.subscribe([topic])
          ig_run_consumer(task, consumer, seen, -> {false})
          expect(ig_until(30) {seen.size >= 100}).to be == true
          system("docker", "restart", "-t", "5", IG_CONTAINER, out: File::NULL)
          ig_wait_ready
          # records produced after the restart must reach the (recovered) member as well
          ig_produce(topic, 100, from: 300)
          expect(ig_until(120) {seen.size == 400}).to be == true
          expect(seen.keys.size).to be == 400
          duplicates = seen.values.sum - 400
          puts "broker restart: generation #{consumer.generation}, duplicates #{duplicates}"
          expect(duplicates).to be <= 400
          consumer.close
        end
      end
    end
  end
end
