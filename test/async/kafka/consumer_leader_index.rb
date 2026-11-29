# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer::Positions leader index" do
  def positions_with(count)
    positions = CK::Consumer::Positions.new(fetch_size: 1000, default_reset: :earliest)
    tps = count.times.map {|i| TP["t", i]}
    positions.assign(tps)
    [positions, tps]
  end

  it "lists the states routed to a broker, follows leader changes and forgets revoked partitions" do
    positions, tps = positions_with(4)
    expect(positions.led_by(1)).to be == []
    tps.each_with_index {|tp, i| positions[tp].leader = i.even? ? 1 : 2}
    expect(positions.led_by(1).map(&:tp)).to be == [tps[0], tps[2]]
    expect(positions.led_by(2).map(&:tp)).to be == [tps[1], tps[3]]
    expect(positions.leader_nodes.sort).to be == [1, 2]

    positions[tps[0]].leader = 2 # the leader moved
    expect(positions.led_by(1).map(&:tp)).to be == [tps[2]]
    expect(positions.led_by(2).map(&:tp)).to be == [tps[1], tps[3], tps[0]]
    positions[tps[2]].leader = nil # unrouted
    expect(positions.led_by(1)).to be == []
    expect(positions.leader_nodes).to be == [2]

    positions.revoke([tps[1]])
    expect(positions.led_by(2).map(&:tp)).to be == [tps[3], tps[0]]
    positions.assign([tps[0]]) # drops the others
    expect(positions.led_by(2).map(&:tp)).to be == [tps[0]]
    positions[tps[0]].leader = 2 # unchanged: no duplicate
    expect(positions.led_by(2).size).to be == 1
  end

  it "answers like a scan of all states, whatever the sequence of changes" do
    random = Random.new(11)
    positions, tps = positions_with(30)
    300.times do
      state = positions[tps.sample(random: random)]
      state.leader = [nil, 1, 2, 3].sample(random: random) if state
      if random.rand < 0.05
        keep = tps.sample(random.rand(20..30), random: random)
        positions.assign(keep)
        tps = keep + (tps - keep) # revoked ones stay out of positions; re-adding below
        positions.assign(tps)
      end
      [1, 2, 3].each do |node|
        expect(positions.led_by(node).sort_by(&:partition)).to be == positions.states.select {|s| s.leader == node}.sort_by(&:partition)
      end
    end
  end
end

describe "Async::Kafka::Consumer wakes only the broker whose partitions were drained" do
  def two_brokers(partitions: 4)
    leaders = Array.new(partitions) {|i| i.even? ? 1 : 2}
    directory = FakeBroker::Directory.new({"t" => leaders})
    FakeBroker.run(directory: directory, node_id: 1) do |one, task|
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      begin
        yield directory, one, two
      ensure
        two.stop
      end
    end
  end

  it "wakes the broker of the polled partition and not the other one, and loses nothing" do
    two_brokers do |directory, one|
      consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options)
      begin
        tps = 4.times.map {|i| TP["t", i]}
        directory.log("t", 0).append(%w[a0 b0])
        consumer.assign(tps)
        fetcher = consumer.fetcher
        expect(ct_until {fetcher.positions.leader_nodes.sort == [1, 2]}).to be == true
        expect(ct_collect(consumer, 2).size).to be == 2
        sleep 0.15 # every fetch fiber is idle again
        woken = Hash.new(0)
        fetcher.instance_variable_get(:@brokers).each do |node, broker|
          broker.define_singleton_method(:wake) {woken[node] += 1; super()}
        end
        directory.log("t", 0).append(%w[c0])
        expect(ct_collect(consumer, 1).map(&:value)).to be == %w[c0]
        sleep 0.15
        # node 1 led partition 0: its fiber was woken by the poll that drained it; node 2's was not woken by that poll
        expect(woken[1]).to be > 0
        before = woken[2]
        directory.log("t", 0).append(%w[d0])
        expect(ct_collect(consumer, 1).map(&:value)).to be == %w[d0]
        expect(woken[2]).to be == before
      ensure
        consumer.close
      end
    end
  end

  it "wakes every broker when draining takes the buffer under its global limit" do
    two_brokers do |directory, one|
      consumer = CK::Consumer.new(bootstrap_servers: one.address,
        **ct_options(max_buffered_records: 4, fetch_max_bytes: 100_000))
      begin
        4.times {|p| directory.log("t", p).append(Array.new(20) {|i| "p#{p}-#{i}"})}
        consumer.assign(4.times.map {|i| TP["t", i]})
        got = ct_collect(consumer, 80, seconds: 8, max_records: 3)
        expect(got.size).to be == 80
        by_partition = got.group_by(&:partition).transform_values {|records| records.map(&:offset)}
        expect(by_partition.keys.sort).to be == [0, 1, 2, 3]
        by_partition.each_value {|offsets| expect(offsets).to be == (0...20).to_a}
      ensure
        consumer.close
      end
    end
  end

  it "does not leave a broker blocked by the global buffer limit when only another broker's partition was drained" do
    two_brokers(partitions: 2) do |directory, one|
      consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(max_buffered_records: 4))
      begin
        directory.log("t", 0).append(Array.new(20) {|i| "p0-#{i}"}) # led by node 1
        directory.log("t", 1).append(Array.new(10) {|i| "p1-#{i}"}) # led by node 2
        consumer.assign([TP["t", 0]])
        fetcher = consumer.fetcher
        expect(ct_until {fetcher.positions.buffered_records >= 4}).to be == true # over the limit
        consumer.assign([TP["t", 0], TP["t", 1]]) # node 2 looks, finds the limit reached and goes back to sleep
        expect(ct_until {fetcher.positions.leader_nodes.sort == [1, 2]}).to be == true
        sleep 0.2
        got = ct_collect(consumer, 30, seconds: 5, max_records: 3)
        expect(got.count {|r| r.partition == 1}).to be == 10
        expect(got.size).to be == 30
      ensure
        consumer.close
      end
    end
  end
end

describe "Async::Kafka::Consumer evicts the fetch fibers of brokers that lead nothing (connections_max_idle)" do
  it "stops the fiber and closes the connection of a broker that lost all its partitions, and starts them again when it leads one" do
    directory = FakeBroker::Directory.new({"t" => [1, 2]})
    FakeBroker.run(directory: directory, node_id: 1) do |one, task|
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(connections_max_idle: 0.4))
      begin
        directory.log("t", 0).append(%w[a0])
        directory.log("t", 1).append(%w[a1])
        consumer.assign([TP["t", 0], TP["t", 1]])
        fetcher = consumer.fetcher
        expect(ct_collect(consumer, 2).map(&:value).sort).to be == %w[a0 a1]
        expect(fetcher.broker_nodes.sort).to be == [1, 2]
        to_node_two = -> {consumer.cluster.connections.count {|c| c.node_id == 2}}
        with_fetch = to_node_two.call
        directory.move_leader("t", 1, 1) # node 2 leads nothing now
        directory.log("t", 1).append(%w[b1])
        expect(ct_collect(consumer, 1).map(&:value)).to be == %w[b1] # routed to node 1
        expect(ct_until(4) {fetcher.broker_nodes == [1]}).to be == true
        expect(ct_until(2) {to_node_two.call == with_fetch - 1}).to be == true # its Fetch connection is closed

        directory.move_leader("t", 1, 2) # and back
        directory.log("t", 1).append(%w[c1])
        expect(ct_collect(consumer, 1, seconds: 5).map(&:value)).to be == %w[c1]
        expect(fetcher.broker_nodes.sort).to be == [1, 2]
      ensure
        consumer.close
        two.stop
      end
    end
  end

  it "keeps a broker that still leads a partition, and validates the option" do
    directory = FakeBroker::Directory.new({"t" => [1, 2]})
    FakeBroker.run(directory: directory, node_id: 1) do |one, task|
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(connections_max_idle: 0.2))
      begin
        consumer.assign([TP["t", 0], TP["t", 1]])
        sleep 1.0
        expect(consumer.fetcher.broker_nodes.sort).to be == [1, 2]
      ensure
        consumer.close
        two.stop
      end
    end
    expect {CK::Consumer::OPTIONS.resolve({connections_max_idle: 0})}.to raise_exception(CK::ConfigError)
  end
end
