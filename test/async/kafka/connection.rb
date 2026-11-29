# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"

AKC = Async::Kafka unless defined?(AKC)

MetadataRequestFor = lambda do |*names|
  klass = Async::Kafka::Protocol::Messages::MetadataRequest
  klass.new(topics: names.map {|n| klass::MetadataRequestTopic.new(name: n)})
end

def reader_tasks
  children = Async::Task.current.children
  (children ? children.each.to_a : []).select {|c| c.annotation.to_s.start_with?("kafka reader") && !c.finished?}
end

def outcome
  yield
rescue => e
  e
end

def closed_port
  server = TCPServer.new("127.0.0.1", 0)
  server.addr[1].tap {server.close}
end

def connection_to(broker, **options)
  AKC::Connection.new("127.0.0.1", broker.port, **options)
end

describe "Async::Kafka::Connection" do
  it "connects, negotiates ApiVersions v3 and exposes the broker's table" do
    FakeBroker.run do |broker|
      conn = connection_to(broker).connect
      expect(conn.connected?).to be == true
      expect(conn.versions[3]).to be == (0..13)
      expect(conn.version_for(AKC::Protocol::Messages::MetadataRequest)).to be == 12
      expect(conn.version_for(AKC::Protocol::Messages::MetadataRequest, cap: 4)).to be == 4
      first = broker.requests.first
      expect([first.api_key, first.version, first.client_id]).to be == [18, 3, "async-kafka"]
      expect(first.message.client_software_name).to be == "async-kafka"
      conn.close
    end
  end

  it "sends the configured client_id" do
    FakeBroker.run do |broker|
      conn = connection_to(broker, client_id: "my-app")
      conn.request(MetadataRequestFor.call)
      expect(broker.requests.map(&:client_id).uniq).to be == ["my-app"]
      conn.close
    end
  end

  it "connects lazily on the first request and returns the decoded response" do
    FakeBroker.run(topics: {"a" => 2}) do |broker|
      conn = connection_to(broker)
      expect(conn.connected?).to be == false
      response = conn.request(MetadataRequestFor.call("a"))
      expect(response).to be_a(AKC::Protocol::Messages::MetadataResponse)
      expect(response.topics.map(&:name)).to be == ["a"]
      expect(response.topics.first.partitions.size).to be == 2
      expect(broker.requests.map(&:api_key)).to be == [18, 3]
      expect(broker.requests.last.version).to be == 12
      conn.close
    end
  end

  it "uses an explicit version when given" do
    FakeBroker.run(topics: {"a" => 1}) do |broker|
      conn = connection_to(broker)
      conn.request(MetadataRequestFor.call("a"), version: 4)
      expect(broker.requests.last.version).to be == 4
      conn.close
    end
  end

  it "falls back through error 35 to the broker's ApiVersions version (down to v0)" do
    [0, 1, 2].each do |broker_max|
      FakeBroker.run(api_versions_max: broker_max) do |broker|
        conn = connection_to(broker).connect
        expect(broker.requests.map(&:version)).to be == [3, broker_max]
        expect(conn.versions[18]).to be == (0..broker_max)
        expect(conn.request(MetadataRequestFor.call).brokers.size).to be == 1
        conn.close
      end
    end
  end

  it "pipelines concurrent requests from many fibers and routes each response to its caller" do
    topics = (1..12).to_h {|i| ["topic-#{i}", i]}
    FakeBroker.run(topics: topics) do |broker, task|
      broker.on(3) {FakeBroker::Delay.new(0.01, nil)}
      conn = connection_to(broker, max_in_flight: 12).connect
      tasks = topics.keys.map do |name|
        task.async {[name, conn.request(MetadataRequestFor.call(name))]}
      end
      tasks.map(&:wait).each do |name, response|
        expect(response.topics.map(&:name)).to be == [name]
        expect(response.topics.first.partitions.size).to be == topics.fetch(name)
      end
      expect(broker.max_pending).to be > 1
      expect(conn.in_flight).to be == 0
      conn.close
    end
  end

  it "never has more than max_in_flight requests outstanding" do
    FakeBroker.run do |broker, task|
      broker.on(3) {FakeBroker::Delay.new(0.02, nil)}
      conn = connection_to(broker, max_in_flight: 2).connect
      6.times.map {task.async {conn.request(MetadataRequestFor.call)}}.each(&:wait)
      expect(broker.max_pending).to be == 2
      conn.close
    end
  end

  it "wraps the correlation id around int32" do
    FakeBroker.run do |broker|
      conn = connection_to(broker).connect
      conn.instance_variable_set(:@correlation_id, 0x7fff_fffe)
      3.times {conn.request(MetadataRequestFor.call)}
      expect(broker.requests.last(3).map(&:correlation_id)).to be == [0x7fff_ffff, 0, 1]
      conn.close
    end
  end

  it "times out a request, closes the connection and fails the other requests in flight" do
    FakeBroker.run do |broker, task|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, request_timeout_overhead: 0.15).connect
      quick = task.async {outcome {conn.request(MetadataRequestFor.call, timeout: 0)}}
      slow = task.async {outcome {conn.request(MetadataRequestFor.call, timeout: 30)}}
      expect(quick.wait).to be_a(AKC::RequestTimeoutError)
      expect(slow.wait).to be_a(AKC::RequestTimeoutError)
      expect(quick.wait.message).to be(:include?, "Metadata v12")
      expect(quick.wait.message).to be(:include?, "127.0.0.1:#{broker.port}")
      expect(conn.closed?).to be == true
      expect(outcome {conn.request(MetadataRequestFor.call)}).to be_a(AKC::ConnectionClosedError)
      expect(reader_tasks).to be == []
    end
  end

  it "caps the deadline, overhead included, with a budget" do
    FakeBroker.run do |broker|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, request_timeout_overhead: 5).connect
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      error = outcome {conn.request(MetadataRequestFor.call, timeout: 30, budget: 0.1)}
      expect(error).to be_a(AKC::RequestTimeoutError)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
      expect(conn.closed?).to be == true
    end
  end

  describe "a budget" do
    it "applies to the wait for an in-flight slot and leaves the connection alone" do
      FakeBroker.run do |broker, task|
        broker.on(3) {FakeBroker::Hang.new}
        conn = connection_to(broker, max_in_flight: 1, request_timeout_overhead: 30).connect
        blocker = task.async {outcome {conn.request(MetadataRequestFor.call, timeout: 30)}}
        task.yield until conn.in_flight == 1
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = task.with_timeout(3) {outcome {conn.request(MetadataRequestFor.call, timeout: 30, budget: 0.1)}}
        expect(error).to be_a(AKC::RequestTimeoutError)
        expect(error.request_sent?).to be == false
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
        expect(conn.closed?).to be == false
        conn.close
        blocker.wait
      end
    end

    it "applies to the connection setup, the ApiVersions handshake included" do
      FakeBroker.run do |broker, task|
        broker.on(18) {FakeBroker::Hang.new}
        conn = connection_to(broker, request_timeout_overhead: 1.0)
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = task.with_timeout(5) {outcome {conn.request(MetadataRequestFor.call, timeout: 0, budget: 0.1)}}
        expect(error).to be_a(AKC::RequestTimeoutError)
        expect(error.request_sent?).to be == false
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 0.7
        conn.close
      end
    end

    it "is one deadline from the start of the call, not a fresh allowance for each step" do
      FakeBroker.run do |broker, task|
        broker.on(3) {FakeBroker::Hang.new}
        conn = connection_to(broker, max_in_flight: 1, request_timeout_overhead: 30).connect
        blocker = task.async {outcome {conn.request(MetadataRequestFor.call, timeout: 30, budget: 0.2)}}
        task.yield until conn.in_flight == 1
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        waiter = task.async {outcome {conn.request(MetadataRequestFor.call, timeout: 30, budget: 0.3)}}
        expect(blocker.wait).to be_a(AKC::RequestTimeoutError) # closes the connection at 0.2s
        expect(waiter.wait).to be_a(AKC::ConnectionError)
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 0.45
      end
    end
  end

  it "derives the deadline base from the request's own wait field" do
    FakeBroker.run do |broker|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, request_timeout_overhead: 0.1).connect
      produce = AKC::Protocol::Messages::ProduceRequest.new(timeout_ms: 20)
      expect(conn.send(:base_timeout, produce, nil)).to be_within(1e-9).of(0.02)
      expect(conn.send(:base_timeout, produce, 3)).to be == 3
      expect(conn.send(:base_timeout, MetadataRequestFor.call, nil)).to be == 0
      conn.close
    end
  end

  it "fails all requests in flight when the broker closes the socket" do
    FakeBroker.run do |broker, task|
      broker.on(3) {FakeBroker::Disconnect.new}
      conn = connection_to(broker).connect
      results = 2.times.map {task.async {outcome {conn.request(MetadataRequestFor.call)}}}.map(&:wait)
      results.each do |error|
        expect(error).to be_a(AKC::ConnectionError)
        expect(error.maybe_delivered?).to be == true
        expect(error.retriable?).to be == false
      end
      expect(conn.closed?).to be == true
      expect(reader_tasks).to be == []
    end
  end

  it "fails the request when the broker closes mid-response" do
    FakeBroker.run do |broker|
      broker.on(3) {FakeBroker::Truncate.new(AKC::Protocol::Messages::MetadataResponse.new)}
      conn = connection_to(broker).connect
      error = outcome {conn.request(MetadataRequestFor.call)}
      expect(error).to be_a(AKC::ConnectionClosedError)
      expect(error.message).to be(:include?, "closed the connection")
      expect(conn.closed?).to be == true
    end
  end

  it "treats an unknown correlation id as fatal" do
    FakeBroker.run do |broker|
      broker.on(3) {FakeBroker::WrongCorrelation.new(AKC::Protocol::Messages::MetadataResponse.new, 424_242)}
      conn = connection_to(broker).connect
      error = outcome {conn.request(MetadataRequestFor.call)}
      expect(error).to be_a(AKC::UnexpectedCorrelationIdError)
      expect(error.message).to be(:include?, "424242")
      expect(conn.closed?).to be == true
    end
  end

  it "rejects a frame larger than max_frame_size" do
    FakeBroker.run do |broker|
      broker.on(3) {FakeBroker::Oversize.new}
      conn = connection_to(broker).connect
      error = outcome {conn.request(MetadataRequestFor.call)}
      expect(error).to be_a(AKC::FrameTooLargeError)
      expect(conn.closed?).to be == true
    end

    FakeBroker.run do |broker|
      conn = connection_to(broker, max_frame_size: 16) # the ApiVersions response is bigger
      expect {conn.connect}.to raise_exception(AKC::FrameTooLargeError)
    end
  end

  it "closes idempotently and leaves no reader task behind" do
    FakeBroker.run do |broker|
      conn = connection_to(broker).connect
      expect(reader_tasks.size).to be == 1
      conn.close
      conn.close
      expect(conn.closed?).to be == true
      expect(reader_tasks).to be == []
      expect(outcome {conn.connect}).to be_a(AKC::ConnectionClosedError)
    end
  end

  it "rejects a non-positive or non-Integer max_in_flight instead of hanging on connect" do
    [0, -1, 2.5, nil].each do |bad|
      expect {AKC::Connection.new("127.0.0.1", 1, max_in_flight: bad)}.to raise_exception(Async::Kafka::ConfigError)
    end
  end

  it "reports request_sent? false when the deadline expires waiting for the write mutex" do
    FakeBroker.run do |broker, task|
      conn = connection_to(broker, request_timeout_overhead: 0.05).connect
      mutex = conn.instance_variable_get(:@write_mutex)
      held = Thread::Queue.new
      holder = task.async {mutex.synchronize {held << 1; sleep 3}}
      held.pop
      error = outcome {task.with_timeout(2) {conn.request(MetadataRequestFor.call, timeout: 0.05)}}
      holder.stop
      expect(error).to be_a(AKC::RequestTimeoutError)
      expect(broker.requests.count {|r| r.api_key == 3}).to be == 0
      expect(error.request_sent?).to be == false
      expect(error.retriable?).to be == true
    end
  end

  it "keeps request_sent? true when the request was written and the response never came" do
    FakeBroker.run do |broker|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, request_timeout_overhead: 0.05).connect
      error = outcome {conn.request(MetadataRequestFor.call, timeout: 0.05)}
      expect(error).to be_a(AKC::RequestTimeoutError)
      expect(error.request_sent?).to be == true
    end
  end

  it "does not mark an already-written request retriable when another request times out unsent and terminates" do
    FakeBroker.run do |broker, task|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, request_timeout_overhead: 0.05).connect
      written = task.async {outcome {conn.request(MetadataRequestFor.call, timeout: 5)}}
      sleep 0.05
      expect(broker.requests.count {|r| r.api_key == 3}).to be == 1
      mutex = conn.instance_variable_get(:@write_mutex)
      held = Thread::Queue.new
      holder = task.async {mutex.synchronize {held << 1; sleep 3}}
      held.pop
      unsent = outcome {task.with_timeout(2) {conn.request(MetadataRequestFor.call, timeout: 0.05)}}
      holder.stop
      expect(unsent.request_sent?).to be == false
      error = written.wait
      expect(error).to be_a(AKC::ConnectionError)
      expect(error.request_sent?).to be == true
      expect(error.retriable?).to be == false
      expect(unsent.request_sent?).to be == false # copies do not alias the originator
    end
  end

  it "fails requests waiting on a connection that is closed under them" do
    FakeBroker.run do |broker, task|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, max_in_flight: 1).connect
      first = task.async {outcome {conn.request(MetadataRequestFor.call)}}
      second = task.async {outcome {conn.request(MetadataRequestFor.call)}} # waits for a free slot
      sleep 0.02
      conn.close
      expect(first.wait).to be_a(AKC::ConnectionClosedError)
      error = second.wait
      expect(error).to be_a(AKC::ConnectionClosedError)
      expect(error.retriable?).to be == true # never sent
    end
  end

  it "raises ConnectFailedError (a retriable dial error) for a closed port" do
    Sync do
      conn = AKC::Connection.new("127.0.0.1", closed_port)
      error = outcome {conn.connect}
      expect(error).to be_a(AKC::ConnectFailedError)
      expect(error.retriable?).to be == true
      expect(error.message).to be(:include?, "127.0.0.1:#{conn.port}")
      expect(conn.closed?).to be == true
      expect(reader_tasks).to be == []
    end
  end

  it "times out a slow connect separately from request timeouts" do
    Sync do
      factory = ->(_host, _port, connect_timeout:) {sleep 5}
      conn = AKC::Connection.new("127.0.0.1", 1, socket_factory: factory, connect_timeout: 0.05)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      error = outcome {conn.connect}
      expect(error).to be_a(AKC::ConnectTimeoutError)
      expect(error.retriable?).to be == true
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
    end
  end

  it "uses an injected socket factory" do
    FakeBroker.run(topics: {"a" => 1}) do |broker|
      calls = []
      factory = lambda do |host, port, connect_timeout:|
        calls << [host, port, connect_timeout]
        TCPSocket.new(host, port)
      end
      conn = connection_to(broker, socket_factory: factory, connect_timeout: 3)
      expect(conn.request(MetadataRequestFor.call("a")).topics.size).to be == 1
      expect(calls).to be == [["127.0.0.1", broker.port, 3]]
      conn.close
    end
  end

  it "reports a response it cannot decode to that caller only" do
    FakeBroker.run do |broker|
      broker.on(3) do |request|
        # A body that is valid framing but garbage for Metadata.
        FakeBroker::GarbageBody.new
      end
      conn = connection_to(broker).connect
      error = outcome {conn.request(MetadataRequestFor.call)}
      expect(error).to be_a(AKC::Protocol::DecodeError)
      expect(conn.closed?).to be == false
      conn.close
    end
  end

  it "writes a request without waiting for a response when asked to (Produce with acks=0)" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      conn = connection_to(broker).connect
      produce = AKC::Protocol::Messages::ProduceRequest.new(acks: 0, timeout_ms: 1000)
      expect(conn.request(produce, response: false)).to be == nil
      expect(conn.in_flight).to be == 0
      # The broker does not answer; the connection stays usable and later responses still match.
      expect(conn.request(MetadataRequestFor.call("t")).topics.size).to be == 1
      expect(broker.requests_for(0).size).to be == 1
      expect(broker.requests_for(0).first.message.acks).to be == 0
      conn.close
    end
  end

  it "terminates the connection when a caller is cancelled while waiting for its response" do
    FakeBroker.run do |broker, parent|
      broker.on(3) {FakeBroker::Hang.new}
      conn = connection_to(broker, max_in_flight: 1).connect
      waiter = parent.async {conn.request(MetadataRequestFor.call)}
      sent = 1000.times.any? {parent.yield; conn.in_flight >= 1}
      expect(sent).to be == true
      waiter.stop
      waiter.wait
      # The abandoned request must not stay registered while its permit is released for the next caller.
      expect(conn.closed?).to be == true
      expect(conn.in_flight).to be == 0
      expect(outcome {conn.request(MetadataRequestFor.call)}).to be_a(AKC::ConnectionClosedError)
    end
  end

  it "keeps the connection when a request finished before the caller was cancelled" do
    FakeBroker.run(topics: {"a" => 1}) do |broker, parent|
      conn = connection_to(broker).connect
      waiter = parent.async {conn.request(MetadataRequestFor.call("a"))}
      waiter.wait
      expect(conn.connected?).to be == true
      expect(conn.in_flight).to be == 0
      conn.close
    end
  end

  it "fails a one-way request on a closed connection without sending anything" do
    FakeBroker.run do |broker|
      conn = connection_to(broker).connect
      conn.close
      produce = AKC::Protocol::Messages::ProduceRequest.new(acks: 0)
      error = outcome {conn.request(produce, response: false)}
      expect(error).to be_a(AKC::ConnectionClosedError)
      expect(error.request_sent?).to be == false
    end
  end

  it "reports request_sent? false when a one-way request times out waiting for the write mutex" do
    FakeBroker.run do |broker, task|
      conn = connection_to(broker, request_timeout_overhead: 0.05).connect
      mutex = conn.instance_variable_get(:@write_mutex)
      held = Thread::Queue.new
      holder = task.async {mutex.synchronize {held << 1; sleep 3}}
      held.pop
      error = outcome {task.with_timeout(2) {conn.request(MetadataRequestFor.call, timeout: 0.05, response: false)}}
      holder.stop
      expect(error).to be_a(AKC::RequestTimeoutError)
      expect(broker.requests.count {|r| r.api_key == 3}).to be == 0
      expect(error.request_sent?).to be == false
      expect(error.retriable?).to be == true
    end
  end

  it "closes the socket and starts no reader when close runs while the socket is being opened" do
    FakeBroker.run do |broker, parent|
      entered = Thread::Queue.new
      gate = Thread::Queue.new
      dialed = []
      factory = lambda do |host, port, **|
        entered << true
        gate.pop
        TCPSocket.new(host, port).tap {|socket| dialed << socket}
      end
      conn = connection_to(broker, socket_factory: factory)
      connecting = parent.async {outcome {conn.connect}}
      entered.pop
      conn.close
      gate << true
      expect(connecting.wait).to be_a(AKC::ConnectionClosedError)
      expect(dialed.size).to be == 1
      expect(dialed.first.closed?).to be == true
      expect(reader_tasks).to be(:empty?)
      expect(broker.requests).to be(:empty?) # no ApiVersions was attempted on the closed connection
    end
  end
end
