# frozen_string_literal: true

require_relative "producer_support"

# The next Produce requests get these scripted outcomes (nil = behave normally); afterwards the broker is normal.
def pt_script(broker, *actions)
  queue = actions.dup
  broker.produce_hook = ->(_call) {queue.shift}
end

def pt_fail(code, topic = "t", partition = 0) = FakeBroker::Fail.new({[topic, partition] => code})

# Values of the records in one Produce request, in order, for one partition.
def pt_call_values(call, partition = 0)
  call.partitions.select {|p| p.partition == partition}.flat_map {|p| p.batches.flat_map {|b| b.records.map(&:value)}}
end

TINY = {max_batch_bytes: 250, linger: 0}.freeze # every ~100 byte record becomes a batch of its own

def pt_record(i) = "v#{i}-" + ("x" * 100)

describe "Async::Kafka::Producer delivery" do
  describe "retries and ordering" do
    it "resends a failed batch before any later batch of the partition (one in flight, no idempotence)" do
      pt_run(topics: {"t" => 1}, idempotent: false, **TINY) do |producer, broker|
        pt_script(broker, pt_fail(7))
        handles = 4.times.map {|i| producer.produce("t", pt_record(i))}
        expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
        sent = broker.produce_calls.map {|call| pt_call_values(call).map {|v| v[0, 2]}}
        expect(sent).to be == [["v0"], ["v0"], ["v1"], ["v2"], ["v3"]]
        expect(pt_log(broker, "t", 0).map {|r| r.value[0, 2]}).to be == %w[v0 v1 v2 v3]
        expect(handles.map {|h| h.report.offset}).to be == [0, 1, 2, 3]
      end
    end

    it "keeps order under retries with idempotence: later batches in flight are resent after the failed one, byte for byte" do
      pt_run(topics: {"t" => 1}, **TINY) do |producer, broker|
        pt_script(broker, pt_fail(7))
        handles = 4.times.map {|i| producer.produce("t", pt_record(i))}
        expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
        expect(pt_log(broker, "t", 0).map {|r| r.value[0, 2]}).to be == %w[v0 v1 v2 v3]
        expect(handles.map {|h| h.report.offset}).to be == [0, 1, 2, 3]

        attempts = broker.produce_calls.group_by {|call| pt_call_values(call).first[0, 2]}
        expect(attempts["v0"].size).to be >= 2
        attempts.each_value do |calls|
          # identical bytes means identical producer id, epoch, base sequence, timestamps and records
          expect(calls.map {|c| c.partitions.first.bytes}.uniq.size).to be == 1
        end
        batches = broker.directory.batches[["t", 0]]
        expect(batches.map(&:base_sequence)).to be == [0, 1, 2, 3]
        expect(batches.map(&:producer_id).uniq.size).to be == 1
        expect(broker.directory.init_requests.size).to be == 1
      end
    end

    it "sends at most one request per partition at a time without idempotence, up to max_in_flight with it" do
      pt_run(topics: {"t" => 1}, idempotent: false, **TINY) do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.02, nil)}
        pt_wait_all(10.times.map {|i| producer.produce("t", pt_record(i))})
        expect(broker.max_pending).to be == 1
        expect(broker.produce_calls.size).to be == 10
      end
      pt_run(topics: {"t" => 1}, **TINY) do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.02, nil)}
        pt_wait_all(10.times.map {|i| producer.produce("t", pt_record(i))})
        expect(broker.max_pending).to be(:between?, 2, 5)
        expect(pt_log(broker, "t", 0).map {|r| r.value[0, 3]}).to be == 10.times.map {|i| "v#{i}-"}
      end
    end

    it "gives up after `retries` and reports the last broker error itself" do
      pt_run(topics: {"t" => 1}, idempotent: false, retries: 2) do |producer, broker|
        broker.produce_hook = ->(_call) {pt_fail(7)}
        error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
        expect(error).to be_a(PK::Errors::RequestTimedOut)
        expect(error.message).to be(:include?, "t-0")
        expect(broker.produce_calls.size).to be == 3
      end
    end

    it "fails records with DeliveryTimeoutError once delivery_timeout has passed, naming the last error" do
      pt_run(topics: {"t" => 1}, idempotent: false, delivery_timeout: 0.5, request_timeout: 0.1) do |producer, broker|
        broker.produce_hook = ->(_call) {pt_fail(19)}
        start = pt_now
        error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
        expect(error).to be_a(PK::DeliveryTimeoutError)
        expect(error.last_error).to be_a(PK::Errors::NotEnoughReplicas)
        expect(error.message).to be(:include?, "NOT_ENOUGH_REPLICAS")
        expect(error.message).to be(:include?, "t-0")
        expect(pt_now - start).to be(:between?, 0.4, 2.0)
        expect(producer.buffered_records).to be == 0
      end
    end

    it "expires batches against an injected clock" do
      directory = FakeBroker::Directory.new({"t" => [-1]})
      now = 1000.0
      pt_run(directory: directory, idempotent: false, delivery_timeout: 120, request_timeout: 1, clock: -> {now}) do |producer|
        handle = producer.produce("t", "v", partition: 0)
        sleep 0.05
        expect(handle.done?).to be == false
        now += 119
        pt_dispatcher(producer).wake
        sleep 0.05
        expect(handle.done?).to be == false
        now += 2
        pt_dispatcher(producer).wake
        expect(pt_outcome {handle.wait(timeout: 2)}).to be_a(PK::DeliveryTimeoutError)
      end
    end
  end

  describe "ambiguous failures (the request may have been applied)" do
    it "without idempotence retries by default: at least once, so the record can be stored twice" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        pt_script(broker, FakeBroker::ApplyThenDisconnect.new)
        report = producer.produce_sync("t", "v", timeout: 3)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[v v]
        expect(report.offset).to be == 1
        expect(broker.produce_calls.size).to be == 2
      end
    end

    it "without idempotence and retry_ambiguous: false fails them with the connection error (at most once)" do
      pt_run(topics: {"t" => 1}, idempotent: false, retry_ambiguous: false) do |producer, broker|
        pt_script(broker, FakeBroker::ApplyThenDisconnect.new)
        error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
        expect(error).to be_a(PK::ConnectionError)
        expect(error.maybe_delivered?).to be == true
        expect(pt_log(broker, "t", 0).size).to be == 1
        expect(producer.produce_sync("t", "next", timeout: 3).offset).to be == 1 # reconnects
      end
    end

    # Appends the request's batches to the log (as a broker does) and then answers `code` for the partitions.
    def append_then_error(code)
      lambda do |call|
        call.partitions.each {|pc| call.broker.directory.append(pc.topic, pc.partition, pc.batches)}
        FakeBroker::Fail.new(call.partitions.to_h {|pc| [[pc.topic, pc.partition], code]})
      end
    end

    [20, 7].each do |code|
      it "without idempotence and retry_ambiguous: false does not resend a batch the broker answered with post-append error #{code}" do
        pt_run(topics: {"t" => 1}, idempotent: false, retry_ambiguous: false) do |producer, broker|
          first = true
          hook = append_then_error(code)
          broker.produce_hook = ->(call) {first ? (first = false; hook.call(call)) : nil}
          error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
          expect(error).to be_a(PK::Error)
          expect(error.retriable?).to be == true # the broker's own classification is unchanged
          expect(pt_log(broker, "t", 0).size).to be == 1 # at most once
          expect(broker.produce_calls.size).to be == 1
        end
      end
    end

    it "still retries errors the broker rejected before appending (error 19) under retry_ambiguous: false" do
      pt_run(topics: {"t" => 1}, idempotent: false, retry_ambiguous: false) do |producer, broker|
        pt_script(broker, pt_fail(19))
        expect(producer.produce_sync("t", "v", timeout: 3).offset).to be == 0
        expect(pt_log(broker, "t", 0).size).to be == 1
      end
    end

    it "retries post-append error 20 with retry_ambiguous: true (at least once)" do
      pt_run(topics: {"t" => 1}, idempotent: false, retry_ambiguous: true) do |producer, broker|
        first = true
        hook = append_then_error(20)
        broker.produce_hook = ->(call) {first ? (first = false; hook.call(call)) : nil}
        producer.produce_sync("t", "v", timeout: 3)
        expect(pt_log(broker, "t", 0).size).to be == 2
      end
    end

    it "with idempotence resends after post-append error 20 and the broker stores the batch once" do
      pt_run(topics: {"t" => 1}, retry_ambiguous: false) do |producer, broker|
        first = true
        hook = append_then_error(20)
        broker.produce_hook = ->(call) {first ? (first = false; hook.call(call)) : nil}
        producer.produce_sync("t", "v", timeout: 3)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[v]
      end
    end

    it "with idempotence treats a Produce response that omits the partition as an unknown outcome (new producer id)" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        first = true
        broker.produce_hook = lambda do |call|
          next nil unless first
          first = false
          call.partitions.each {|pc| broker.directory.append(pc.topic, pc.partition, pc.batches)} # stored...
          PK::Protocol::Messages::ProduceResponse.new(responses: [], throttle_time_ms: 0)       # ...but not reported
        end
        expect(pt_outcome {producer.produce_sync("t", "a", timeout: 3)}).to be_a(PK::Error)
        report = pt_outcome {producer.produce_sync("t", "b", timeout: 3)}
        expect(report).not.to be_a(StandardError)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[a b] # "b" is really stored, not swallowed as a duplicate
      end
    end

    it "with idempotence resends with the same sequence and the broker's duplicate detection stores it once" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        pt_script(broker, FakeBroker::ApplyThenDisconnect.new)
        report = producer.produce_sync("t", "v", timeout: 3)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[v]
        expect(report.offset).to be == 0 # the broker told us where it already was
        sent = broker.produce_calls.map {|c| c.partitions.first.bytes}
        expect(sent.size).to be == 2
        expect(sent.uniq.size).to be == 1
      end
    end

    # The response of the first Produce is lost after the broker stored it; then dialing the broker for the retry
    # fails with `error`. That setup failure proves nothing about the first request, so its sequence number is
    # consumed: a later record must not reuse it (the broker would answer DUPLICATE_SEQUENCE_NUMBER and the record
    # would be reported delivered without being stored).
    [
      ["an authentication failure", -> {PK::AuthenticationError.new("scripted SASL failure")}],
      ["a TLS failure", -> {PK::TlsError.new("scripted TLS failure")}]
    ].each do |name, error|
      it "does not reuse the sequence of a stored batch whose retry then fails with #{name} while dialing" do
        pt_run(topics: {"t" => 1}) do |producer, broker|
          armed = false
          failed = false
          broker.produce_hook = lambda do |_call|
            next nil if armed
            armed = true
            FakeBroker::ApplyThenDisconnect.new
          end
          original = pt_cluster(producer).method(:connection)
          pt_cluster(producer).define_singleton_method(:connection) do |node_id, **options|
            if armed && !failed && options[:purpose] == :produce
              failed = true
              raise error.call
            end
            original.call(node_id, **options)
          end
          failure = pt_outcome {producer.produce_sync("t", "first", timeout: 3)}
          expect(failure).to be_a(PK::Error)
          expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[first] # stored although the response was lost
          later = pt_outcome {producer.produce_sync("t", "second", timeout: 3)}
          expect(later).to be_a(PK::DeliveryReport)
          expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[first second] # and "second" really is stored
        end
      end
    end

    it "does not reuse the sequence of a stored batch whose retry runs out of delivery_timeout while dialing" do
      pt_run(topics: {"t" => 1}, delivery_timeout: 0.5, request_timeout: 0.1) do |producer, broker|
        armed = false
        stalled = false
        broker.produce_hook = lambda do |_call|
          next nil if armed
          armed = true
          FakeBroker::ApplyThenDisconnect.new
        end
        original = pt_cluster(producer).method(:connection)
        pt_cluster(producer).define_singleton_method(:connection) do |node_id, **options|
          if armed && !stalled && options[:purpose] == :produce
            stalled = true
            sleep # the dial never completes: the delivery budget ends it
          end
          original.call(node_id, **options)
        end
        failure = pt_outcome {producer.produce_sync("t", "first", timeout: 3)}
        expect(failure).to be_a(PK::DeliveryTimeoutError)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[first]
        expect(pt_outcome {producer.produce_sync("t", "second", timeout: 3)}).to be_a(PK::DeliveryReport)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == %w[first second]
      end
    end

    it "treats DUPLICATE_SEQUENCE_NUMBER as success with an unknown offset when the broker does not say where" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        pt_script(broker, pt_fail(46))
        report = producer.produce_sync("t", "v", timeout: 3)
        expect(report.offset).to be == -1
        expect(report.partition).to be == 0
        expect(broker.produce_calls.size).to be == 1
      end
    end

    it "does not treat DUPLICATE_SEQUENCE_NUMBER as success without idempotence" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        pt_script(broker, pt_fail(46))
        expect(pt_outcome {producer.produce_sync("t", "v", timeout: 3)}).to be_a(PK::Errors::DuplicateSequenceNumber)
      end
    end

    it "retries a request that was never written (connect failure) even when ambiguity is not allowed" do
      directory = FakeBroker::Directory.new({"t" => [2]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        two.stop # the metadata still names it as leader, at a port nobody listens on
        producer = PK::Producer.new(bootstrap_servers: one.address,
          **pt_options(idempotent: false, retry_ambiguous: false, connect_timeout: 0.5))
        begin
          handle = producer.produce("t", "v")
          sleep 0.2
          expect(handle.done?).to be == false
          expect(one.produce_calls).to be == []
          directory.topics["t"][0] = 1
          expect(handle.wait(timeout: 3).offset).to be == 0
          expect(pt_log(one, "t", 0).size).to be == 1
        ensure
          producer.close(flush: false)
        end
      end
    end
  end

  describe "broker errors" do
    it "fails only the batch the broker rejected with a non-retriable error, and takes its sequence back" do
      pt_run(topics: {"t" => 2}, linger: 0.05) do |producer, broker|
        pt_script(broker, pt_fail(29, "t", 1))
        good = producer.produce("t", "good", partition: 0)
        bad = producer.produce("t", "bad", partition: 1)
        expect(good.wait(timeout: 2).offset).to be == 0
        error = pt_outcome {bad.wait(timeout: 2)}
        expect(error).to be_a(PK::Errors::TopicAuthorizationFailed)
        expect(error.message).to be(:include?, "t-1")

        again = producer.produce_sync("t", "again", partition: 1, timeout: 2)
        expect(again.offset).to be == 0
        expect(broker.directory.batches[["t", 1]].map(&:base_sequence)).to be == [0] # the failed attempt used 0 too
        expect(broker.directory.init_requests.size).to be == 1
      end
    end

    it "splits a batch the broker keeps rejecting as MESSAGE_TOO_LARGE down to single records, each failing with its own error" do
      pt_run(topics: {"t" => 1}, linger: 0.05, idempotent: false) do |producer, broker|
        broker.produce_hook = ->(_call) {pt_fail(10)}
        handles = 3.times.map {|i| producer.produce("t", "v#{i}")}
        errors = pt_wait_all(handles)
        expect(errors.map(&:class).uniq).to be == [PK::Errors::MessageTooLarge]
        expect(errors.map(&:object_id).uniq.size).to be == 3
        expect(errors.first.message).to be(:include?, "t-0 (1 records)")
        expect(broker.produce_calls.size).to be > 1
      end
    end

    it "includes the broker's error message and fails records whose partition the response omitted" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        resp = PK::Protocol::Messages::ProduceResponse
        pt_script(broker, resp.new(responses: []))
        error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
        expect(error).to be_a(PK::Errors::UnknownServerError)
        expect(error.message).to be(:include?, "omitted the partition")
      end
    end

    it "fails records with UnsupportedVersionError when the broker has no Produce API" do
      ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges.delete(0)
      FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(idempotent: false))
        begin
          error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
          expect(error).to be_a(PK::UnsupportedVersionError)
          expect(error.message).to be(:include?, "Produce")
        ensure
          producer.close(flush: false)
        end
      end
    end

    it "fails only the batch whose Produce response is garbled and keeps the producer running" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        calls = 0
        broker.on(0) do |request|
          calls += 1
          calls == 1 ? FakeBroker::GarbageBody.new : broker.send(:default_response, request)
        end
        error = pt_outcome {producer.produce_sync("t", "bad", timeout: 3)}
        expect(error).to be_a(PK::Protocol::DecodeError)
        expect(error).to be_a(PK::Error)
        expect(error).not.to be_a(PK::ProducerFatalError)
        producer.produce_sync("t", "good", timeout: 3)
        expect(pt_values(broker)).to be(:include?, "good")
      end
    end

    it "fails only the batch that cannot be encoded and keeps the producer running" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        producer.produce_sync("t", "warm", timeout: 3)
        sender = pt_dispatcher(producer).instance_variable_get(:@senders).values.first
        real = sender.method(:build_request)
        broken = true
        sender.define_singleton_method(:build_request) do |batches|
          if broken
            broken = false
            raise PK::Protocol::EncodeError, "cannot encode"
          end
          real.call(batches)
        end
        error = pt_outcome {producer.produce_sync("t", "bad", timeout: 3)}
        expect(error).to be_a(PK::Protocol::EncodeError)
        expect(error).not.to be_a(PK::ProducerFatalError)
        producer.produce_sync("t", "good", timeout: 3)
        expect(pt_values(broker)).to be(:include?, "good")
      end
    end

    it "waits out the throttle time the broker asks for" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        producer.produce_sync("t", "warm", timeout: 3)
        broker.throttle_ms = 300
        producer.produce_sync("t", "first", timeout: 3)
        start = pt_now
        producer.produce_sync("t", "second", timeout: 3)
        expect(pt_now - start).to be >= 0.25
      end
    end
  end

  describe "acks" do
    it "acks=0 reads no response and completes the records right after the write (offset -1)" do
      pt_run(topics: {"t" => 1}, acks: 0, idempotent: false) do |producer, broker|
        expect(producer.idempotent?).to be == false
        reports = 3.times.map {|i| producer.produce("t", "v#{i}", partition: 0).wait(timeout: 2)}
        expect(reports.map(&:offset)).to be == [-1, -1, -1]
        expect(reports.map(&:partition)).to be == [0, 0, 0]
        expect(broker.requests_for(0).map {|r| r.message.acks}.uniq).to be == [0]
        expect(broker.requests_for(0).map(&:connection).uniq.size).to be == 1 # still the same live connection
        expect(pt_until {pt_log(broker, "t", 0).size == 3}).to be == true
      end
    end

    it "acks=1 sends acks 1 and reports the broker's offsets" do
      pt_run(topics: {"t" => 1}, acks: 1, idempotent: false) do |producer, broker|
        expect(producer.idempotent?).to be == false
        reports = 2.times.map {|i| producer.produce("t", "v#{i}").wait(timeout: 2)}
        expect(reports.map(&:offset)).to be == [0, 1]
        expect(broker.requests_for(0).first.message.acks).to be == 1
      end
    end

    it "sends timeout_ms from request_timeout" do
      pt_run(topics: {"t" => 1}, request_timeout: 2.5, delivery_timeout: 10) do |producer, broker|
        producer.produce_sync("t", "v", timeout: 3)
        expect(broker.requests_for(0).first.message.timeout_ms).to be == 2500
      end
    end
  end

  describe "idempotence" do
    # A real broker has no producer state for a producer id on a fresh partition and then accepts whatever base
    # sequence arrives first (strict_first_sequence: false). If the first batch fails transiently (NOT_LEADER while
    # the partition is still coming up) while later batches are already in flight, those would be stored first, and
    # the failed one could never be stored again: OUT_OF_ORDER_SEQUENCE_NUMBER until its delivery_timeout.
    it "keeps a single batch in flight per partition until the first one is acknowledged" do
      directory = FakeBroker::Directory.new({"t" => 1}, strict_first_sequence: false)
      pt_run(directory: directory, delivery_timeout: 3, **TINY) do |producer, broker|
        pt_script(broker, pt_fail(6, "t", 0))
        handles = 6.times.map {|i| producer.produce("t", pt_record(i), partition: 0)}
        expect(pt_wait_all(handles).map {|r| r.is_a?(StandardError) ? r.class : :ok}).to be == [:ok] * 6
        expect(pt_log(broker, "t", 0).map(&:value)).to be == 6.times.map {|i| pt_record(i)}
        expect(broker.directory.batches[["t", 0]].map(&:base_sequence)).to be == [0, 1, 2, 3, 4, 5]
      end
    end

    it "assigns per-partition sequences that grow by the batch's record count, with one producer id" do
      pt_run(topics: {"t" => 2}, linger: 10, delivery_timeout: 60) do |producer, broker|
        [[0, 5], [1, 2], [0, 3], [1, 1], [0, 1]].each do |partition, count|
          count.times {|i| producer.produce("t", "p#{partition}-#{i}", partition: partition)}
          producer.flush(timeout: 5)
        end
        p0 = broker.directory.batches[["t", 0]]
        p1 = broker.directory.batches[["t", 1]]
        expect(p0.map(&:base_sequence)).to be == [0, 5, 8]
        expect(p0.map {|b| b.records.size}).to be == [5, 3, 1]
        expect(p1.map(&:base_sequence)).to be == [0, 2]
        ids = (p0 + p1).map {|b| [b.producer_id, b.producer_epoch]}.uniq
        expect(ids.size).to be == 1
        expect(ids.first[0]).to be >= 1000
        expect(broker.directory.init_requests.size).to be == 1
      end
    end

    it "wraps sequence numbers from 2**31-1 to 0" do
      expect(PK::Producer::Sequence.add(2**31 - 1, 1)).to be == 0
      expect(PK::Producer::Sequence.add(2**31 - 3, 5)).to be == 2
      expect(PK::Producer::Sequence.add(0, 0)).to be == 0

      directory = FakeBroker::Directory.new({"t" => 2}, strict_first_sequence: false)
      pt_run(directory: directory, linger: 10, delivery_timeout: 60) do |producer, broker|
        producer.produce("t", "warm", partition: 1)
        producer.flush(timeout: 5)
        queue = pt_accumulator(producer).send(:queue_for, "t", 0)
        queue.next_sequence = queue.acked_sequence = 2**31 - 3
        [5, 2, 1].each do |count|
          count.times {|i| producer.produce("t", "w#{i}", partition: 0)}
          producer.flush(timeout: 5)
        end
        expect(broker.directory.batches[["t", 0]].map(&:base_sequence)).to be == [2**31 - 3, 2, 4]
        expect(pt_log(broker, "t", 0).size).to be == 8
      end
    end

    it "acquires the producer id lazily, once, with InitProducerId v4 for a non-transactional producer" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        sleep 0.05
        expect(broker.requests_for(22)).to be == []
        producer.produce_sync("t", "a", timeout: 3)
        producer.produce_sync("t", "b", timeout: 3)
        expect(broker.requests_for(22).size).to be == 1
        expect(broker.requests_for(22).first.version).to be == 4
      end
    end

    it "retries InitProducerId on retriable errors" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        answers = [14, 15]
        broker.on(22) do |request|
          code = answers.shift
          code ? PK::Protocol::Messages::InitProducerIdResponse.new(error_code: code) :
            PK::Protocol::Messages::InitProducerIdResponse.new(producer_id: 77, producer_epoch: 3)
        end
        expect(producer.produce_sync("t", "v", timeout: 3).offset).to be == 0
        expect(broker.requests_for(22).size).to be == 3
        batch = broker.directory.batches[["t", 0]].first
        expect([batch.producer_id, batch.producer_epoch]).to be == [77, 3]
      end
    end

    it "fails everything with ProducerFatalError when InitProducerId is not authorized" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        broker.on(22) {PK::Protocol::Messages::InitProducerIdResponse.new(error_code: 31)}
        error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
        expect(error).to be_a(PK::ProducerFatalError)
        expect(error.message).to be(:include?, "IdempotentWrite")
        expect(error.cause).to be_a(PK::Errors::ClusterAuthorizationFailed)
        expect {producer.produce("t", "again")}.to raise_exception(PK::ProducerFatalError)
      end
    end

    it "fails with a clear ProducerFatalError when the broker has no InitProducerId API" do
      ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges.delete(22)
      FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
        begin
          error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
          expect(error).to be_a(PK::ProducerFatalError)
          expect(error.message).to be(:include?, "idempotent: false")
        ensure
          producer.close(flush: false)
        end
      end
    end

    describe "producer id recovery" do
      it "gets a new producer id and renumbers from 0 after UNKNOWN_PRODUCER_ID, keeping the order" do
        pt_run(topics: {"t" => 1}, **TINY) do |producer, broker|
          pt_script(broker, pt_fail(59))
          handles = 4.times.map {|i| producer.produce("t", pt_record(i))}
          expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
          expect(broker.directory.init_requests.size).to be == 2
          batches = broker.directory.batches[["t", 0]]
          expect(batches.map(&:base_sequence)).to be == [0, 1, 2, 3]
          expect(batches.map(&:producer_id).uniq.size).to be == 1
          expect(batches.first.producer_id).to be == 1002 # the second id handed out
          expect(pt_log(broker, "t", 0).map {|r| r.value[0, 2]}).to be == %w[v0 v1 v2 v3]
          expect(producer.instance_variable_get(:@idempotence).resets_total).to be == 1
        end
      end

      it "recovers from an out-of-order error for the batch that should have been next" do
        pt_run(topics: {"t" => 1}) do |producer, broker|
          producer.produce_sync("t", "a", timeout: 3)
          pt_script(broker, pt_fail(45))
          expect(producer.produce_sync("t", "b", timeout: 3).offset).to be == 1
          expect(broker.directory.init_requests.size).to be == 2
          expect(broker.directory.batches[["t", 0]].map(&:base_sequence)).to be == [0, 0]
          expect(broker.directory.batches[["t", 0]].map(&:producer_id).uniq.size).to be == 2
        end
      end

      it "recovers from INVALID_PRODUCER_EPOCH and PRODUCER_FENCED the same way" do
        [47, 90].each do |code|
          pt_run(topics: {"t" => 1}) do |producer, broker|
            pt_script(broker, pt_fail(code))
            expect(producer.produce_sync("t", "v", timeout: 3).offset).to be == 0
            expect(broker.directory.init_requests.size).to be == 2
          end
        end
      end

      it "gives up with ProducerFatalError when resets do not help, in bounded time" do
        pt_run(topics: {"t" => 1}) do |producer, broker|
          broker.produce_hook = ->(_call) {pt_fail(59)}
          start = pt_now
          error = pt_outcome {producer.produce_sync("t", "v", timeout: 10)}
          expect(error).to be_a(PK::ProducerFatalError)
          expect(error.message).to be(:include?, "UNKNOWN_PRODUCER_ID")
          expect(pt_now - start).to be < 5
          expect(broker.directory.init_requests.size).to be <= 7
          expect {producer.produce("t", "again")}.to raise_exception(PK::ProducerFatalError)
        end
      end

      it "resets the producer id after a batch timed out (its outcome is unknown)" do
        pt_run(topics: {"t" => 1}, delivery_timeout: 0.5, request_timeout: 0.1) do |producer, broker|
          first = producer.produce_sync("t", "a", timeout: 3)
          pt_script(broker, *Array.new(200) {pt_fail(7)})
          error = pt_outcome {producer.produce_sync("t", "lost", timeout: 3)}
          expect(error).to be_a(PK::DeliveryTimeoutError)
          broker.produce_hook = nil
          expect(producer.produce_sync("t", "after", timeout: 3).offset).to be == 1
          expect(broker.directory.init_requests.size).to be == 2
          last = broker.directory.batches[["t", 0]].last
          expect(last.base_sequence).to be == 0
          expect(last.producer_id).not.to be == broker.directory.batches[["t", 0]].first.producer_id
        end
      end
    end
  end

  describe "metadata" do
    it "refreshes metadata exactly once for many concurrent NOT_LEADER failures and then follows the new leaders" do
      directory = FakeBroker::Directory.new({"t" => [1, 1, 1]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        # The Metadata answer takes 300 ms, far longer than the retry backoff (10 ms): the failed batches wait for
        # that round instead of going to the old leader again and failing once more.
        [one, two].each {|broker| broker.on(3) {|_request| FakeBroker::Delay.new(0.3, nil)}}
        producer = PK::Producer.new(bootstrap_servers: one.address,
          **pt_options(max_batch_bytes: 250, linger: 0))
        begin
          3.times {|p| producer.produce_sync("t", "warm-#{p}", partition: p, timeout: 3)}
          directory.topics["t"] = [2, 2, 2] # the producer does not know yet
          before = one.requests_for(3).size + two.requests_for(3).size
          stale_before = one.produce_calls.size
          handles = 9.times.map {|i| producer.produce("t", pt_record(i), partition: i % 3)}
          expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
          after = one.requests_for(3).size + two.requests_for(3).size
          expect(after - before).to be == 1
          expect(two.produce_calls.flat_map {|c| c.partitions.size}.sum).to be >= 3
          3.times {|p| expect(pt_log(two, "t", p).size).to be == 4} # the warm-up record and three more
          # Only the first attempts hit the old leader: the retries were held until the round was done.
          expect(one.produce_calls.size - stale_before).to be <= 3
          expect(one.produce_calls.size - stale_before).to be >= 1
        ensure
          producer.close(flush: false)
        end
      end
    end

    it "holds a batch that failed with NOT_LEADER_OR_FOLLOWER until the metadata round it asked for is done" do
      directory = FakeBroker::Directory.new({"t" => [1]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        [one, two].each {|broker| broker.on(3) {|_request| FakeBroker::Delay.new(0.3, nil)}}
        producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options(retries: 2, linger: 0))
        begin
          producer.produce_sync("t", "warm", partition: 0, timeout: 3)
          directory.topics["t"] = [2]
          # Two retries would have been spent (and the record failed) within the 300 ms of the round.
          expect(producer.produce_sync("t", "after-move", partition: 0, timeout: 3).offset).to be == 1
          expect(one.produce_calls.size).to be == 2 # the warm-up and the one stale attempt
          expect(pt_log(two, "t", 0).size).to be == 2
        ensure
          producer.close(flush: false)
        end
      end
    end

    it "releases held batches after a failed round so that they retry and run out of their retries as before" do
      directory = FakeBroker::Directory.new({"t" => [1]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, _task|
        producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options(retries: 1, linger: 0, delivery_timeout: 5))
        begin
          producer.produce_sync("t", "warm", partition: 0, timeout: 3)
          one.on(3) {|_request| FakeBroker::Disconnect.new}
          directory.topics["t"] = [9] # nobody
          handle = producer.produce("t", "lost", partition: 0)
          outcome = pt_outcome {handle.wait(timeout: 4)}
          expect(outcome).to be_a(StandardError)
          expect(outcome).not.to be_a(PK::DeliveryTimeoutError)
        ensure
          producer.close(flush: false)
        end
      end
    end

    describe "leader hints (KIP-951)" do
      def hinted_cluster
        directory = FakeBroker::Directory.new({"t" => [1]})
        FakeBroker.run(directory: directory, node_id: 1) do |one, task|
          two = FakeBroker.new(node_id: 2, directory: directory).start(task)
          one.leader_hints = true
          yield directory, one, two
        end
      end

      it "follows the leader named in the Produce response without any Metadata request" do
        hinted_cluster do |directory, one, two|
          producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options(linger: 0))
          begin
            producer.produce_sync("t", "warm", partition: 0, timeout: 3)
            expect(producer.produce_sync("t", "warm2", partition: 0, timeout: 3).offset).to be == 1
            directory.move_leader("t", 0, 2) # the epoch goes up; the producer does not know
            before = one.requests_for(3).size + two.requests_for(3).size
            expect(producer.produce_sync("t", "moved", partition: 0, timeout: 3).offset).to be == 2
            expect(one.requests_for(3).size + two.requests_for(3).size - before).to be == 0
            expect(two.produce_calls.size).to be == 1
            expect(pt_log(two, "t", 0).size).to be == 3
          ensure
            producer.close(flush: false)
          end
        end
      end

      it "adds a broker it did not know from node_endpoints" do
        directory = FakeBroker::Directory.new({"t" => [1]})
        FakeBroker.run(directory: directory, node_id: 1) do |one, task|
          one.leader_hints = true
          producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options(linger: 0))
          begin
            producer.produce_sync("t", "warm", partition: 0, timeout: 3)
            two = FakeBroker.new(node_id: 2, directory: directory).start(task) # joins after the producer's metadata
            one.hint_endpoints = [2]
            directory.move_leader("t", 0, 2)
            before = one.requests_for(3).size + two.requests_for(3).size
            expect(pt_cluster(producer).cached_metadata.brokers.key?(2)).to be == false
            expect(producer.produce_sync("t", "moved", partition: 0, timeout: 3).offset).to be == 1
            expect(one.requests_for(3).size + two.requests_for(3).size - before).to be == 0
            expect(pt_cluster(producer).cached_metadata.brokers.key?(2)).to be == true
          ensure
            producer.close(flush: false)
          end
        end
      end

      it "ignores a hint whose leader_epoch is not newer than the cached one, and refreshes metadata instead" do
        hinted_cluster do |directory, one, two|
          producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options(linger: 0))
          begin
            producer.produce_sync("t", "warm", partition: 0, timeout: 3)
            cluster = pt_cluster(producer)
            epoch = cluster.cached_metadata.topics["t"].partition(0).leader_epoch
            # The leader moved without a new epoch (the hint says epoch == cached): the hint is stale.
            directory.topics["t"] = [2]
            before = one.requests_for(3).size + two.requests_for(3).size
            expect(producer.produce_sync("t", "moved", partition: 0, timeout: 3).offset).to be == 1
            expect(one.requests_for(3).size + two.requests_for(3).size - before).to be == 1
            expect(cluster.cached_metadata.topics["t"].partition(0).leader_epoch).to be == epoch
          ensure
            producer.close(flush: false)
          end
        end
      end

      it "applies a hint only when its epoch is newer (Cluster#apply_leader_hint)" do
        hinted_cluster do |directory, one, _two|
          cluster = PK::Cluster.new(bootstrap_servers: one.address)
          begin
            cluster.refresh_metadata!(force: true)
            epoch = cluster.cached_metadata.topics["t"].partition(0).leader_epoch
            expect(cluster.apply_leader_hint("t", 0, leader_id: 2, leader_epoch: epoch)).to be == false
            expect(cluster.apply_leader_hint("t", 0, leader_id: 2, leader_epoch: epoch + 1)).to be == true
            expect(cluster.cached_metadata.topics["t"].partition(0).leader).to be == 2
            expect(cluster.apply_leader_hint("t", 0, leader_id: 1, leader_epoch: epoch + 1)).to be == false # not newer
            expect(cluster.apply_leader_hint("t", 0, leader_id: 7, leader_epoch: epoch + 5)).to be == false # unknown broker
            expect(cluster.apply_leader_hint("t", 3, leader_id: 1, leader_epoch: epoch + 5)).to be == false # unknown partition
            expect(cluster.cached_metadata.topics["t"].partition(0).leader).to be == 2
          ensure
            cluster.close
          end
        end
      end
    end

    it "backs off between age-triggered metadata refreshes that keep failing instead of redialling in a loop" do
      pt_run(topics: {"t" => 1}, metadata_max_age: 0.1, connect_timeout: 0.2, retry_backoff: 0.2,
        retry_backoff_max: 0.5) do |producer, broker, _task|
        producer.produce_sync("t", "v", timeout: 3)
        cluster = pt_cluster(producer)
        calls = 0
        cluster.singleton_class.prepend(Module.new {define_method(:refresh_metadata!) {|*a, **k| calls += 1; super(*a, **k)}})
        broker.stop
        sleep 1.0
        expect(calls).to be <= 8
        expect(calls).to be >= 1
      end
    end

    it "renews metadata of a topic that was served from already cached (shared cluster) metadata" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
        cluster = PK::Cluster.new(bootstrap_servers: broker.address, metadata_max_age: 0.2)
        cluster.refresh_metadata!(force: true) # all topics, as a consumer or admin sharing the cluster would
        producer = PK::Producer.new(cluster: cluster, **pt_options)
        begin
          producer.produce_sync("t", "v", timeout: 3)
          broker.directory.topics["t"] << 1 << 1 # expand to 3 partitions
          expect(pt_until(3) {cluster.cached_metadata.topics["t"].partitions.size == 3}).to be == true
        ensure
          producer.close(flush: false)
        end
      end
    end

    it "picks up a leader that comes back after UNKNOWN_TOPIC_OR_PARTITION / LEADER_NOT_AVAILABLE" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        pt_script(broker, pt_fail(5), pt_fail(3))
        expect(producer.produce_sync("t", "v", timeout: 3).offset).to be == 0
        expect(broker.produce_calls.size).to be == 3
      end
    end
  end
end

describe "Async::Kafka::Producer delivery_timeout for batches in flight" do
  def silent_broker
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
      yield broker, task
    end
  end

  it "fails a batch at delivery_timeout even though the request deadline (request_timeout + overhead) is later" do
    silent_broker do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address,
        **pt_options(delivery_timeout: 0.5, request_timeout: 0.1, request_timeout_overhead: 1.0, linger: 0))
      begin
        started = pt_now
        handle = producer.produce("t", "v")
        error = pt_outcome {handle.wait(timeout: 5)}
        elapsed = pt_now - started
        expect(error).to be_a(PK::DeliveryTimeoutError)
        expect(elapsed).to be < 0.9 # the request deadline alone is 1.1s
        expect(broker.requests_for(0).size).to be == 1 # it was sent: the batch really was in flight
      ensure
        producer.close(flush: false)
      end
    end
  end

  it "keeps working afterwards: the abandoned request costs the connection, not the producer" do
    silent_broker do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address,
        **pt_options(delivery_timeout: 0.5, request_timeout: 0.1, request_timeout_overhead: 1.0, linger: 0))
      begin
        expect(pt_outcome {producer.produce("t", "lost").wait(timeout: 5)}).to be_a(PK::DeliveryTimeoutError)
        broker.produce_hook = nil
        report = producer.produce("t", "later").wait(timeout: 5)
        expect(report).to be_a(PK::DeliveryReport)
      ensure
        producer.close(flush: false)
      end
    end
  end

  it "retries the batches that still have budget when another batch of the request ran out" do
    FakeBroker.run(topics: {"t" => 2}) do |broker|
      broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
      producer = PK::Producer.new(bootstrap_servers: broker.address, idempotent: false,
        **pt_options(delivery_timeout: 0.6, request_timeout: 0.1, request_timeout_overhead: 1.0, linger: 0.4))
      begin
        old = producer.produce("t", "old", partition: 0)
        sleep 0.25
        young = producer.produce("t", "young", partition: 1)
        begin
          producer.flush(timeout: 0.01) # seals both batches so that one request carries them
        rescue PK::WaitTimeoutError
          nil
        end
        expect(pt_until {broker.requests_for(0).size == 1}).to be == true
        broker.produce_hook = nil # the broker recovers; the first request keeps hanging
        expect(pt_outcome {old.wait(timeout: 5)}).to be_a(PK::DeliveryTimeoutError)
        expect(pt_outcome {young.wait(timeout: 5)}).to be_a(PK::DeliveryReport)
        expect(broker.requests_for(0).size).to be == 2
      ensure
        producer.close(flush: false)
      end
    end
  end

  # Nothing was written (the request waits for the connection's write lock), so running out of budget is not an
  # ambiguous outcome: the expired batch is a plain delivery timeout, the younger one is retried and delivered.
  it "retries the younger batch and marks nothing ambiguous when the budget runs out before any byte is written" do
    pt_run(topics: {"t" => 2}, idempotent: false, retry_ambiguous: false, linger: 0.3, request_timeout: 0.3,
      delivery_timeout: 0.6, request_timeout_overhead: 5) do |producer, broker, task|
      producer.produce("t", "warm", partition: 0)
      producer.flush(timeout: 3)
      conn = pt_cluster(producer).connection(broker.node_id, purpose: :produce, owner: producer)
      mutex = conn.instance_variable_get(:@write_mutex)
      held = Thread::Queue.new
      holder = task.async {mutex.synchronize {held << 1; sleep 5}}
      held.pop
      old = producer.produce("t", "old", partition: 0)
      sleep 0.2
      young = producer.produce("t", "young", partition: 1)
      begin
        producer.flush(timeout: 0.01) # seals both batches so that one request carries them
      rescue PK::WaitTimeoutError
        nil
      end
      old_result = pt_outcome {old.wait(timeout: 3)}
      expect(old_result).to be_a(PK::DeliveryTimeoutError)
      holder.stop # the write lock frees up
      expect(pt_outcome {young.wait(timeout: 3)}).to be_a(PK::DeliveryReport)
      expect(pt_values(broker)).to be == ["warm", "young"]
    end
  end
end

describe "Async::Kafka::Producer InitProducerId failures" do
  it "asks for fresh metadata when the cached brokers cannot be reached, so moved brokers are found" do
    pt_run(topics: {"t" => 1}) do |producer, broker|
      cluster = pt_cluster(producer)
      state = {refreshes: 0, failed: 0, refreshes_when_failed: nil}
      cluster.singleton_class.prepend(Module.new do
        define_method(:refresh_metadata!) do |*args, **kwargs|
          state[:refreshes] += 1
          super(*args, **kwargs)
        end

        define_method(:request) do |node_id, message, **options|
          if message.is_a?(PK::Protocol::Messages::InitProducerIdRequest) && state[:failed] < 1
            state[:failed] += 1
            state[:refreshes_when_failed] = state[:refreshes]
            raise PK::ConnectFailedError, "cached broker is unreachable"
          end
          super(node_id, message, **options)
        end
      end)
      handle = producer.produce("t", "v")
      expect(pt_until {state[:failed] == 1}).to be == true
      # Nothing else asks for metadata here (no Produce is sent without a producer id, the cached leader is
      # known, metadata_max_age is 300 s), so only the failure itself can have triggered a refresh.
      expect(pt_until {state[:refreshes] > state[:refreshes_when_failed]}).to be == true
      expect(handle.wait(timeout: 3)).to be_a(PK::DeliveryReport)
    end
  end
end

describe "Async::Kafka::Producer throttling" do
  Throttled = Struct.new(:responses, :throttle_time_ms) unless defined?(Throttled)

  def sender_of(producer) = pt_dispatcher(producer).instance_variable_get(:@senders).values.first
  def throttle!(sender, ms) = sender.send(:handle_response, [], Throttled.new([], ms))
  def throttled_until(sender) = sender.instance_variable_get(:@throttled_until)

  it "keeps the later deadline when a later response reports a shorter throttle" do
    pt_run(topics: {"t" => 1}) do |producer, _broker|
      producer.produce_sync("t", "warm", timeout: 3)
      sender = sender_of(producer)
      throttle!(sender, 2000)
      deadline = throttled_until(sender)
      throttle!(sender, 100) # another in-flight request's answer, handled a moment later
      expect(throttled_until(sender)).to be >= deadline
    end
  end

  it "still extends the pause when a later response asks for longer" do
    pt_run(topics: {"t" => 1}) do |producer, _broker|
      producer.produce_sync("t", "warm", timeout: 3)
      sender = sender_of(producer)
      throttle!(sender, 100)
      before = throttled_until(sender)
      throttle!(sender, 2000)
      expect(throttled_until(sender)).to be > before
    end
  end

  it "keeps waiting when a response extends the throttle while the sender is already sleeping it out" do
    pt_run(topics: {"t" => 1}, linger: 0) do |producer, broker, task|
      producer.produce_sync("t", "warm", timeout: 3)
      sender = sender_of(producer)
      sent = broker.produce_calls.size
      started = pt_now
      throttle!(sender, 150)
      handle = producer.produce("t", "held") # the sender wakes up and sleeps the 150 ms
      sleep 0.05
      throttle!(sender, 500) # a response of an earlier in-flight request, 50 ms in
      sleep 0.2 # past the original deadline (150 ms), well before the extended one (550 ms)
      expect(broker.produce_calls.size).to be == sent
      expect(handle.wait(timeout: 3)).to be_a(PK::DeliveryReport)
      expect(pt_now - started).to be >= 0.5
    end
  end
end
