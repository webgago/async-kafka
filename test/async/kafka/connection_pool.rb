# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"

AKP = Async::Kafka unless defined?(AKP)

describe "Async::Kafka::ConnectionPool" do
  # A pool whose first dial stalls inside the socket factory until `release` is pushed; `started` is pushed
  # when that dial has begun.
  def stalled_first_dial
    started = Thread::Queue.new
    release = Thread::Queue.new
    first = true
    pool = AKP::ConnectionPool.new do |host, port, node_id|
      hold = first
      first = false
      factory = lambda do |h, p, **|
        if hold
          started << true
          release.pop
        end
        TCPSocket.new(h, p)
      end
      AKP::Connection.new(host, port, node_id: node_id, socket_factory: factory)
    end
    [pool, started, release]
  end

  def outcome
    yield
  rescue => e
    e
  end

  it "dials once per key and reuses the connection" do
    FakeBroker.run do |broker|
      pool = AKP::ConnectionPool.new {|host, port, node_id| AKP::Connection.new(host, port, node_id: node_id)}
      first = pool.checkout([1, :normal], "127.0.0.1", broker.port, node_id: 1)
      expect(pool.checkout([1, :normal], "127.0.0.1", broker.port, node_id: 1)).to be_equal(first)
      expect(pool.size).to be == 1
      pool.close
    end
  end

  it "does not hand out a connection dialed for another address under the same key" do
    FakeBroker.run do |old_broker|
      FakeBroker.run do |new_broker|
        pool = AKP::ConnectionPool.new {|host, port, node_id| AKP::Connection.new(host, port, node_id: node_id)}
        old = pool.checkout([1, :normal], "127.0.0.1", old_broker.port, node_id: 1)
        current = pool.checkout([1, :normal], "127.0.0.1", new_broker.port, node_id: 1)
        expect(current.port).to be == new_broker.port
        expect(old.closed?).to be == true
        pool.close
      end
    end
  end

  it "discards a dial that was in progress when close_where hit its key" do
    FakeBroker.run do |old_broker, task|
      FakeBroker.run do |new_broker|
        pool, started, release = stalled_first_dial
        key = [1, :normal]
        dial = task.async {outcome {pool.checkout(key, "127.0.0.1", old_broker.port, node_id: 1)}}
        started.pop
        pool.close_where {|k| k.first == 1} # metadata moved node 1 to new_broker while the dial was suspended
        release << true
        expect(dial.wait).to be_a(AKP::ConnectionClosedError)
        expect(pool.size).to be == 0 # nothing cached for the old address
        current = pool.checkout(key, "127.0.0.1", new_broker.port, node_id: 1)
        expect(current.port).to be == new_broker.port
        pool.close
      end
    end
  end

  it "fails a checkout queued behind a dial that close_where invalidated instead of dialing the old address" do
    FakeBroker.run do |old_broker, task|
      FakeBroker.run do |new_broker|
        pool, started, release = stalled_first_dial
        key = [1, :normal]
        dialing = task.async {outcome {pool.checkout(key, "127.0.0.1", old_broker.port, node_id: 1)}}
        started.pop
        queued = task.async {outcome {pool.checkout(key, "127.0.0.1", old_broker.port, node_id: 1)}} # waits for the key lock
        pool.close_where {|k| k.first == 1} # metadata moved node 1 to new_broker
        release << true
        expect(dialing.wait).to be_a(AKP::ConnectionClosedError)
        queued_error = queued.wait
        expect(queued_error).to be_a(AKP::ConnectionClosedError)
        expect(queued_error.request_sent?).to be == false
        expect(pool.size).to be == 0 # nothing cached for the old address
        expect(pool.checkout(key, "127.0.0.1", new_broker.port, node_id: 1).port).to be == new_broker.port
        pool.close
      end
    end
  end

  it "keeps a dial in progress for keys close_where did not match" do
    FakeBroker.run do |broker, task|
      pool, started, release = stalled_first_dial
      dial = task.async {outcome {pool.checkout([1, :normal], "127.0.0.1", broker.port, node_id: 1)}}
      started.pop
      pool.close_where {|k| k.first == 2}
      release << true
      expect(dial.wait).to be_a(AKP::Connection)
      expect(pool.size).to be == 1
      pool.close
    end
  end

  it "closes the connection of a dial that finishes after the pool was closed" do
    FakeBroker.run do |broker, task|
      pool, started, release = stalled_first_dial
      dial = task.async {outcome {pool.checkout([1, :normal], "127.0.0.1", broker.port, node_id: 1)}}
      started.pop
      pool.close
      release << true
      expect(dial.wait).to be_a(AKP::ConnectionClosedError)
      expect(pool.size).to be == 0
    end
  end

  it "keeps no lock or generation for a closed owner's key, nor for one that is still busy" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
      cluster = AKP::Cluster.new(bootstrap_servers: broker.address)
      cluster.refresh_metadata!
      pool = cluster.instance_variable_get(:@pool)
      owners = Array.new(3) {Object.new}
      owners.each do |owner|
        cluster.connection(broker.node_id, purpose: :group, owner: owner)
        cluster.close_owner_connections(owner)
      end
      leftovers = pool.instance_variable_get(:@locks).keys.select {|key| owners.any? {|owner| key.last.equal?(owner)}}
      expect(leftovers).to be == []
      # a key another fiber still holds keeps its lock
      lock = pool.instance_variable_get(:@locks)[[:busy]]
      lock.synchronize do
        pool.close_where {|key| key == [:busy]}
        expect(pool.instance_variable_get(:@locks).key?([:busy])).to be == true
      end
      cluster.close
    end
  end
  it "keeps no lock or generation for a closed owner's key whose dial was interrupted, or with a queued caller when it closed" do
    FakeBroker.run do |broker, task|
      pool, started, release = stalled_first_dial
      locks = pool.instance_variable_get(:@locks)
      generations = pool.instance_variable_get(:@generations)
      owner = Object.new
      key = [1, :group, owner]
      dial = task.async {outcome {pool.checkout(key, "127.0.0.1", broker.port, node_id: 1)}}
      started.pop
      pool.close_where {|k| k.size == 3 && k[2].equal?(owner)} # the owner closes while its dial is in progress
      release << true
      expect(dial.wait).to be_a(AKP::ConnectionClosedError)
      expect([locks.key?(key), generations.key?(key)]).to be == [false, false]

      # a caller queued behind a lock holder when the owner closes
      other = [2, :group, Object.new]
      lock = locks[other]
      queued = nil
      lock.synchronize do
        queued = task.async {outcome {pool.checkout(other, "127.0.0.1", broker.port, node_id: 2)}}
        sleep 0.01
        pool.close_where {|k| k == other}
        expect([locks.key?(other), generations.key?(other)]).to be == [true, true] # the waiter still needs them
      end
      expect(queued.wait).to be_a(AKP::ConnectionClosedError)
      expect([locks.key?(other), generations.key?(other)]).to be == [false, false]
      pool.close
    end
  end
end
