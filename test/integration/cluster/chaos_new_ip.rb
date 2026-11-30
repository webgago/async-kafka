# frozen_string_literal: true

# Chaos: a broker comes back on a new IP address, as a Kubernetes pod does when it is rescheduled. The test client has to
# run where the brokers' advertised host names resolve, so it runs in a container on the compose network and talks to
# broker1:9094, broker2:9094 and broker3:9094 (the INTERNAL listener, whose advertised names are those); the test process
# on the host drives the chaos and checks what the client reports (chaos_client.rb runs the workload of
# chaos_workload.rb: an idempotent acks=all producer and a two-member consumer group on a 3-partition, 3-replica topic).
# The broker that leads partition 0 is stopped, taken off the network (its name stops resolving), put back on it with a
# different address (docker network connect --ip) and started 10 seconds later; the partition is then handed back to it
# (preferred leader election), so the clients have to go to it. The client must dial the name again,
# reach the new address (it reports every address a name led to) and go on with the same producer and consumers.
# Needs docker to run the `ruby` image (CHAOS_CLIENT_IMAGE, default ruby:3.4; async and its dependencies are installed in it at start, at the versions of the lock file).
# Inert unless KAFKA_CLUSTER is set; needs test/integration/cluster/docker-compose.yml.
require "json"
require "ipaddr"
require_relative "chaos_support"

if ENV["KAFKA_CLUSTER"]
  describe "Clients when a broker comes back on a new IP address" do
    ROOT = File.expand_path("../../..", __dir__)
    CLIENT_IMAGE = ENV.fetch("CHAOS_CLIENT_IMAGE", "ruby:3.4")
    # The runtime dependencies of the gem (async and what it needs), at the exact versions this process runs with (the lock
    # file's), so that the container's client is the host's.
    CLIENT_GEMS = begin
      pending = Gem.loaded_specs.fetch("async-kafka").runtime_dependencies.map(&:name)
      found = {}
      until pending.empty?
        spec = Gem.loaded_specs.fetch(pending.shift)
        next if found.key?(spec.name)
        found[spec.name] = spec.version.to_s
        pending.concat(spec.runtime_dependencies.map(&:name))
      end
      found.map {|name, version| "#{name}:#{version}"}.join(" ")
    end
    DOWN_FOR = 10 # seconds the broker stays off the network and stopped, with its name unresolvable

    def cl_network
      cl_docker("inspect", "-f", "{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}", cl_container(1)).split.first
    end

    def cl_ip(node, network)
      cl_docker("inspect", "-f", "{{with index .NetworkSettings.Networks \"#{network}\"}}{{.IPAddress}}{{end}}", cl_container(node)).strip
    end

    # An unused address near the top of the network's range.
    def cl_free_ip(network, node)
      subnets = cl_docker("network", "inspect", "-f", "{{range .IPAM.Config}}{{.Subnet}} {{end}}", network).split
      range = IPAddr.new(subnets.find {|subnet| subnet.include?(".")}).to_range
      IPAddr.new(range.last.to_i - 30 - node, Socket::AF_INET).to_s
    end

    # The client container: JSON lines on its stdout become events.
    class Client
      attr_reader :events, :errors

      def initialize(name, network, env)
        @name = name
        @events = []
        @errors = []
        @mutex = Mutex.new
        args = env.flat_map {|key, value| ["-e", "#{key}=#{value}"]}
        script = "gem install #{CLIENT_GEMS} --ignore-dependencies --no-document --quiet >&2 && " \
          "exec ruby -I/src/lib /src/test/integration/cluster/chaos_client.rb"
        @stdin, stdout, stderr, @wait = Open3.popen3("docker", "run", "--rm", "-i", "--name", name, "--network", network,
          *args, "-v", "#{ROOT}:/src:ro", CLIENT_IMAGE, "sh", "-c", script)
        @readers = [
          Thread.new {stdout.each_line {|line| record(line)}},
          Thread.new {stderr.each_line {|line| @mutex.synchronize {@errors << line.chomp}}}
        ]
      end

      def record(line)
        event = line.start_with?("{") ? JSON.parse(line) : nil
        @mutex.synchronize {event ? @events << event : @errors << line.chomp}
      rescue JSON::ParserError
        @mutex.synchronize {@errors << line.chomp}
      end

      def wait_event(name, seconds)
        deadline = cl_clock + seconds
        loop do
          found = @mutex.synchronize {@events.reverse.find {|event| event["event"] == name}}
          return found if found
          raise "no #{name} event from the client within #{seconds}s; its output: #{@errors.last(15).join(" | ")}" if cl_clock > deadline
          raise "the client exited without a #{name} event; its output: #{@errors.last(15).join(" | ")}" unless @wait.alive?
          sleep 0.2
        end
      end

      def progress = @mutex.synchronize {@events.reverse.find {|event| event["event"] == "progress"}}

      def stop = (@stdin.puts("stop") rescue nil)

      def close
        Open3.capture3("docker", "rm", "-f", @name) # --rm may already be removing it
        @readers.each {|thread| thread.join(5)}
      end
    end

    def run_new_ip(protocol)
      topic = cl_create_topic("cl-chaos-newip", partitions: 3)
      network = cl_network
      victim = cl_partition(topic, 0).leader
      container = cl_container(victim)
      old_ip = cl_ip(victim, network)
      new_ip = cl_free_ip(network, victim)
      puts "  network #{network}; partition 0 is led by node #{victim} (#{container}, broker#{victim}): #{old_ip} -> #{new_ip}"
      client = Client.new("kafka-chaos-client-#{Process.pid}", network, {"KAFKA_CLUSTER" => "1", "CHAOS_TOPIC" => topic,
        "CHAOS_BOOTSTRAP" => CL_INTERNAL, "CHAOS_PROTOCOL" => protocol})
      begin
        client.wait_event("ready", 360)
        cl_stop(victim)
        cl_docker("network", "disconnect", network, container)
        cl_docker("network", "connect", "--ip", new_ip, "--alias", "broker#{victim}", network, container)
        sleep DOWN_FOR
        cl_start(victim)
        actual = cl_ip(victim, network)
        expect(actual).to be == new_ip
        3.times {|p| cl_wait_partition(topic, p, isr: [1, 2, 3], seconds: 180)}
        # The leadership went to the other brokers and would stay there for minutes: hand partition 0 back to its preferred
        # leader, so that the clients have to reach the broker at its new address.
        cl_wait("partition 0 led by node #{victim} again", seconds: 120, every: 2) do
          begin
            cl_cli("kafka-leader-election.sh", "--election-type", "PREFERRED", "--topic", topic, "--partition", "0")
          rescue RuntimeError => e
            raise IT::Error, e.message
          end
          cl_partition(topic, 0).leader == victim
        end
        base = client.progress
        deadline = cl_clock + 150
        sleep 0.5 until (now = client.progress) && now["acked"] >= base["acked"] + 400 && now["delivered"] >= base["delivered"] + 400 || cl_clock > deadline
        client.stop
        message = client.wait_event("result", 240)
        [message["result"], message["addresses"], message["dial_failures"], old_ip, new_ip, victim]
      ensure
        client.close
        # Back on the network under its name, whatever happened above.
        cl_docker("network", "connect", "--alias", "broker#{victim}", network, container) if cl_ip(victim, network).empty?
        cl_restore(topic, partitions: 3)
      end
    end

    it "dials the advertised name again and carries on with the same clients (classic group protocol)" do
      result, addresses, dial_failures, old_ip, new_ip, victim = run_new_ip("classic")
      cl_print_chaos("broker on a new IP", result)
      puts "  addresses the client reached: #{addresses}; failed dials: #{dial_failures}"
      expect(addresses["broker#{victim}"]).to be(:include?, old_ip)
      expect(addresses["broker#{victim}"]).to be(:include?, new_ip)
      cl_check_chaos(result, max_ack_latency: 90, max_consume_gap: 90)
    end
  end
end
