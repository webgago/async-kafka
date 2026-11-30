# frozen_string_literal: true

# The client side of chaos_new_ip.rb, run inside a container on the compose network (so that it reaches the brokers by
# their advertised host names, broker1:9094 and so on, like a pod would): the chaos workload (an idempotent producer and
# a two-member consumer group), reporting to the test on stdout, one JSON object per line:
#   {"event":"connect","host":"broker1","ip":"172.20.0.3"}   every address a host name was dialled at, the first time
#   {"event":"ready"}                                         warmed up (300 records acknowledged and delivered)
#   {"event":"progress","acked":..,"delivered":..}            every second
#   {"event":"result","result":{..},"addresses":{..}}         after "stop" was read on stdin
# Environment: KAFKA_CLUSTER=1, CHAOS_BOOTSTRAP, CHAOS_TOPIC, CHAOS_PROTOCOL (classic or consumer).
# Does nothing when loaded by the test runner (only when run as a script).
require "json"
require_relative "chaos_workload"

if ENV["KAFKA_CLUSTER"] && $PROGRAM_NAME == __FILE__
  $stdout.sync = true
  emit = ->(**event) {puts JSON.generate(event)}
  addresses = Hash.new {|hash, host| hash[host] = []}
  dial_failures = Hash.new(0)
  # The gem's own factory, plus a record of where each host name led.
  factory = lambda do |host, port, connect_timeout:|
    socket = Async::Kafka::Connection::DEFAULT_SOCKET_FACTORY.call(host, port, connect_timeout: connect_timeout)
    ip = socket.remote_address.ip_address
    unless addresses[host].include?(ip)
      addresses[host] << ip
      emit.call(event: "connect", host: host, ip: ip)
    end
    socket
  rescue SystemCallError, SocketError => e
    dial_failures["#{host}: #{e.class}"] += 1
    raise
  end
  stop = Thread.new {Thread.current.report_on_exception = false; while (line = $stdin.gets); break if line.strip == "stop"; end}

  Sync do
    work = ClChaosWorkload.new(topic: ENV.fetch("CHAOS_TOPIC"), bootstrap: ENV.fetch("CHAOS_BOOTSTRAP"),
      group_protocol: ENV.fetch("CHAOS_PROTOCOL", "classic").to_sym, socket_factory: factory)
    begin
      work.start
      work.wait_until(120, "the warm-up") {work.acked >= 300 && work.delivered_unique >= 300}
      work.sample(:steady_before)
      emit.call(event: "ready")
      while stop.alive?
        sleep 1
        emit.call(event: "progress", acked: work.acked, delivered: work.delivered_unique, produced: work.produced)
      end
      work.sample(:steady_after)
      result = work.finish
      emit.call(event: "result", result: result, addresses: addresses, dial_failures: dial_failures)
    ensure
      work.shutdown
    end
  end
end
