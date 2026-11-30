#!/usr/bin/env ruby
# frozen_string_literal: true

# Leak soak: runs every client type against a real broker for SOAK_DURATION seconds with churn (members joining and
# leaving, topics created and deleted, connections cut), samples memory/objects/fds and fails when a count keeps
# growing after the warm-up. See docs/TESTING.md ("The soak").
#
#   KAFKA_BOOTSTRAP=localhost:9092 SOAK_DURATION=300 bundle exec ruby soak/run.rb      # or: bundle exec rake soak
#
# Environment (all optional): SOAK_DURATION (s, 300), SOAK_WARMUP (s, 20% of the duration, at most 180),
# SOAK_INTERVAL (s between samples, 10), SOAK_RATE (records/s produced, 200), SOAK_STORM_EVERY (s between forced
# connection cuts, 60; 0 = never), SOAK_CHURN_EVERY (s between group member / topic changes, 20), SOAK_CSV (path of
# the samples CSV, soak-samples.csv), SOAK_SLACK_<COLUMN> (absolute slack, see LIMITS), SOAK_NO_FAIL=1 (report only).
require "async"
require "async/kafka"
require "json"
require "objspace"
require "securerandom"
require_relative "analysis"

BOOTSTRAP = ENV.fetch("KAFKA_BOOTSTRAP", "localhost:9092")
DURATION = Float(ENV.fetch("SOAK_DURATION", "300"))
WARMUP = Float(ENV.fetch("SOAK_WARMUP") {[DURATION * 0.2, 180].min})
INTERVAL = Float(ENV.fetch("SOAK_INTERVAL", "10"))
RATE = Integer(ENV.fetch("SOAK_RATE", "200"))
STORM_EVERY = Float(ENV.fetch("SOAK_STORM_EVERY", "60"))
CHURN_EVERY = Float(ENV.fetch("SOAK_CHURN_EVERY", "20"))
CSV_PATH = ENV.fetch("SOAK_CSV", "soak-samples.csv")
RUN = SecureRandom.hex(3)
STATIC_TOPICS = Array.new(8) {|i| "soak-#{RUN}-static-#{i}"}
CHURN_PREFIX = "soak-#{RUN}-churn-"

# column => [absolute slack, percent of the first-quarter median] a series may grow by (last-quarter median minus
# first-quarter median) before the run fails. Counts that must return to a baseline get a constant slack only: a
# member's fetchers and connections are alive while it is in the group, so the sawtooth is a few units wide.
# "tasks" counts finished Async::Task objects too (a closed connection keeps its finished reader task until its pool
# slot is reused), so it gets a wider slack than "live_tasks", which counts only the running ones.
LIMITS = {
  "heap_live_slots" => [0, 10], "old_objects" => [0, 10], "rss_kb" => [16384, 20],
  "fds" => [8, 0], "connections" => [6, 0], "tasks" => [60, 0], "live_tasks" => [30, 0], "fibers" => [40, 0], "threads" => [2, 0],
  "ios" => [10, 0], "batches" => [20, 0], "buffers" => [20, 0], "producers" => [0, 0], "consumers" => [3, 0]
}.freeze

KEY_CLASSES = {
  "connections" => "Async::Kafka::Connection", "tasks" => "Async::Task", "fibers" => "Fiber", "threads" => "Thread",
  "ios" => "IO", "batches" => "Async::Kafka::Producer::Batch", "buffers" => "Async::Kafka::Consumer::PartitionBuffer",
  "producers" => "Async::Kafka::Producer", "consumers" => "Async::Kafka::Consumer"
}.freeze

def log(message) = $stderr.puts("#{Time.now.strftime("%H:%M:%S")} soak: #{message}")

# ---- measurement ----------------------------------------------------------------------------------------------

def rss_kb
  if File.readable?("/proc/self/status")
    File.foreach("/proc/self/status") {|line| return line.split[1].to_i if line.start_with?("VmRSS:")}
  end
  `ps -o rss= -p #{Process.pid}`.to_i
end

def fd_count
  dir = File.directory?("/proc/self/fd") ? "/proc/self/fd" : "/dev/fd"
  Dir.children(dir).size
rescue SystemCallError
  -1
end

# One pass over the heap: instances per class name. Also returns the Async::Kafka classes for the end-of-run diff.
def class_tally
  tally = Hash.new(0)
  klass = Kernel.instance_method(:class)
  ObjectSpace.each_object do |object|
    tally[klass.bind_call(object).name || "(anonymous)"] += 1
  end
  tally
end

# Live (not finished) Async::Task instances by annotation: the diff of two of these says which component's fibers pile up.
def task_tally
  tally = Hash.new(0)
  ObjectSpace.each_object(Async::Task) do |task|
    next if task.finished?
    tally[task.annotation.to_s.gsub(/\d+(\.\d+)?/, "N")[0, 60]] += 1
  end
  tally
end

# Async::Task objects that finished but are still reachable (a growing Async::Task count with a flat Fiber count means
# these pile up): by annotation, and the classes of the objects that still reference a few of them.
def finished_task_report
  by_annotation = Hash.new(0)
  samples = []
  ObjectSpace.each_object(Async::Task) do |task|
    next unless task.finished?
    by_annotation[task.annotation.to_s.gsub(/\d+(\.\d+)?/, "N")[0, 60]] += 1
    samples << task if samples.size < 3
  end
  referrers = samples.map do |task|
    holders = []
    ObjectSpace.each_object do |object|
      next if object.equal?(task) || object.equal?(samples)
      holders << Kernel.instance_method(:class).bind_call(object).name.to_s if ObjectSpace.reachable_objects_from(object)&.any? {|ref| ref.equal?(task)}
    end
    holders.tally.sort_by {|_, n| -n}.first(4).map {|name, n| "#{name} x#{n}"}.join(", ")
  end
  [by_annotation, referrers]
end

def sample(at, counters)
  GC.start(full_mark: true, immediate_sweep: true)
  stat = GC.stat
  tally = class_tally
  row = {
    "t" => at.round(1), "rss_kb" => rss_kb, "heap_live_slots" => stat[:heap_live_slots], "old_objects" => stat[:old_objects],
    "allocated" => stat[:total_allocated_objects], "freed" => stat[:total_freed_objects], "fds" => fd_count
  }
  KEY_CLASSES.each {|column, name| row[column] = tally[name]}
  live = task_tally
  row["live_tasks"] = live.values.sum # tasks - live_tasks: finished ones that are still referenced
  row.merge!(counters.transform_keys(&:to_s))
  [row, tally, live]
end

# ---- connection cutting -----------------------------------------------------------------------------------------

# A socket_factory that remembers its sockets, so a storm can shut them all down (the client sees EOF / resets and
# has to reconnect everywhere at once: producer, consumers, processor, admin).
class CuttingFactory
  attr_reader :cut

  def initialize
    @sockets = []
    @cut = 0
  end

  def call(host, port, connect_timeout:)
    socket = Async::Kafka::Connection::DEFAULT_SOCKET_FACTORY.call(host, port, connect_timeout: connect_timeout)
    @sockets.reject!(&:closed?)
    @sockets << socket
    socket
  end

  def cut_all
    @sockets.reject!(&:closed?)
    @sockets.each do |socket|
      socket.shutdown
      @cut += 1
    rescue SystemCallError, IOError
      nil
    end
  end
end

# ---- the workload -----------------------------------------------------------------------------------------------

# Every counter exists from the start, so the first sample (and the CSV header taken from it) has all the columns.
COUNTER_NAMES = %i[produced delivered failed processed member_consumed handler_errors errors topics_created topics_deleted
  members_joined members_left admin_calls admin_opened storms].freeze
COUNTERS = Hash.new(0).merge!(COUNTER_NAMES.to_h {|name| [name, 0]})
FACTORY = CuttingFactory.new

def client_options = {bootstrap_servers: BOOTSTRAP, socket_factory: FACTORY}

def guarded(what)
  yield
rescue Async::Stop
  raise
rescue => error
  COUNTERS[:errors] += 1
  log "#{what}: #{error.class}: #{error.message[0, 160]}"
  sleep 1
  retry
end

def produce_loop(producer, churn)
  tick = 0.05
  per_tick = [RATE * tick, 1].max.round
  n = 0
  loop do
    per_tick.times do
      topic = (n % 20 == 0 && !churn.empty?) ? churn.last : STATIC_TOPICS[n % STATIC_TOPICS.size]
      producer.produce(topic, "value-#{n}" * 8, key: "k#{n % 97}") do |handle|
        COUNTERS[handle.succeeded? ? :delivered : :failed] += 1
      end
      n += 1
    end
    COUNTERS[:produced] = n
    sleep tick
  rescue Async::Kafka::BufferFullError
    sleep 0.2
  end
end

# Creates a topic every CHURN_EVERY seconds, writes to it for a while, then deletes the oldest ones: the producer,
# the consumer pattern subscription and the metadata cache must forget deleted topics.
def churn_loop(admin, churn)
  index = 0
  loop do
    name = "#{CHURN_PREFIX}#{index += 1}"
    admin.create_topic(name, partitions: 2, if_not_exists: true)
    churn << name
    COUNTERS[:topics_created] += 1
    sleep CHURN_EVERY
    while churn.size > 2
      old = churn.shift
      begin
        admin.delete_topic(old)
        COUNTERS[:topics_deleted] += 1
      rescue Async::Kafka::Error => error
        log "delete #{old}: #{error.class}"
      end
    end
  end
end

def admin_loop(admin)
  round = 0
  loop do
    admin.topics
    admin.list_groups
    admin.describe_cluster
    admin.describe_configs(:topic, STATIC_TOPICS.first)
    round += 1
    if round % 5 == 0 # a short-lived Admin: its connections must be released on close
      Async::Kafka::Admin.open(**client_options) {|extra| extra.topics}
      COUNTERS[:admin_opened] += 1
    end
    COUNTERS[:admin_calls] += 1
    sleep INTERVAL / 2
  end
end

def member_loop(group)
  guarded("group member") do
    Async::Kafka::Consumer.open(**client_options, group_id: group, auto_offset_reset: :latest, session_timeout: 10) do |consumer|
      consumer.subscribe(STATIC_TOPICS)
      n = 0
      loop do
        consumer.poll(timeout: 1.0).each do |record|
          COUNTERS[:member_consumed] += 1
          consumer.commit(record) if (n += 1) % 100 == 0
        end
      end
    end
  end
end

# Members of one group join (a new task) and leave (the oldest is stopped) every CHURN_EVERY seconds, each time a
# rebalance for the others.
def members_loop(group)
  parent = Async::Task.current # the members are its children: stopping this task stops them too
  members = []
  loop do
    members << parent.async {member_loop(group)}
    COUNTERS[:members_joined] += 1
    if members.size > 2
      members.shift.stop
      COUNTERS[:members_left] += 1
    end
    sleep CHURN_EVERY * 1.5
  end
end

def processor_loop
  guarded("processor") do
    processor = Async::Kafka::Processor.new([*STATIC_TOPICS, /#{Regexp.escape(CHURN_PREFIX)}.*/], **client_options,
      group_id: "soak-#{RUN}-processor", auto_offset_reset: :latest, session_timeout: 10, ordering: :key, concurrency: 8,
      metadata_max_age: 30, on_error: ->(_error, _message) {COUNTERS[:handler_errors] += 1})
    processor.run {|_message| COUNTERS[:processed] += 1}
  end
end

def storm_loop
  return if STORM_EVERY <= 0
  loop do
    sleep STORM_EVERY
    FACTORY.cut_all
    COUNTERS[:storms] += 1
    log "connection storm ##{COUNTERS[:storms]} (#{FACTORY.cut} sockets cut so far)"
  end
end

# ---- run ---------------------------------------------------------------------------------------------------------

samples = []
first_tally = last_tally = first_tasks = last_tasks = finished = referrers = nil

Sync do |task|
  admin = Async::Kafka::Admin.new(**client_options)
  STATIC_TOPICS.each {|name| admin.create_topic(name, partitions: 3, if_not_exists: true)}
  producer = Async::Kafka::Producer.new(**client_options, linger: 0.005, metadata_max_idle: 30, metadata_max_age: 30)
  raise "the producer is not idempotent" unless producer.idempotent?
  churn = []
  group = "soak-#{RUN}-members"
  workers = [
    task.async {guarded("producer") {produce_loop(producer, churn)}},
    task.async {guarded("churn") {churn_loop(admin, churn)}},
    task.async {guarded("admin") {admin_loop(admin)}},
    task.async {members_loop(group)},
    task.async {processor_loop},
    task.async {storm_loop}
  ]
  log "run #{RUN}: #{DURATION.to_i}s (warm-up #{WARMUP.to_i}s), #{RATE} rec/s, broker #{BOOTSTRAP}, ruby #{RUBY_VERSION}"
  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  loop do
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    row, tally, tasks = sample(elapsed, COUNTERS.merge(cut: FACTORY.cut))
    samples << row
    first_tally, first_tasks = tally, tasks if first_tally.nil? && elapsed >= WARMUP
    last_tally = tally
    last_tasks = tasks
    log row.slice("t", "rss_kb", "heap_live_slots", "fds", "connections", "tasks", "batches", "buffers").map {|k, v| "#{k}=#{v}"}.join(" ") +
      " produced=#{COUNTERS[:produced]} delivered=#{COUNTERS[:delivered]} processed=#{COUNTERS[:processed]} errors=#{COUNTERS[:errors]}"
    if elapsed >= DURATION # still running: look at what is retained before anything is shut down
      finished, referrers = finished_task_report
      break
    end
    sleep INTERVAL
  end
  workers.each(&:stop)
  begin
    producer.close(timeout: 10)
    admin.close
  rescue => error
    log "shutdown: #{error.class}: #{error.message[0, 160]}"
  end
end

# ---- report ------------------------------------------------------------------------------------------------------

columns = samples.first.keys
File.write(CSV_PATH, ([columns.join(",")] + samples.map {|row| columns.map {|c| row[c]}.join(",")}).join("\n") + "\n")

window = samples.select {|row| row["t"] >= WARMUP}
abort "soak: no samples after the warm-up (duration #{DURATION}, warm-up #{WARMUP}, interval #{INTERVAL})" if window.size < 4
times = window.map {|row| row["t"]}

verdicts = LIMITS.map do |column, (abs, pct)|
  abs = Integer(ENV.fetch("SOAK_SLACK_#{column.upcase}", abs))
  Soak::Analysis.judge(column, times, window.map {|row| row[column]}, slack_abs: abs, slack_pct: pct)
end

puts "\nsamples (CSV: #{CSV_PATH}), post-warm-up window #{times.first}s..#{times.last}s (#{window.size} samples)"
puts format("%-16s %12s %12s %14s %12s %12s  %s", "series", "first 1/4", "last 1/4", "slope/min", "fit growth", "limit", "verdict")
verdicts.each do |v|
  puts format("%-16s %12.1f %12.1f %14.2f %12.1f %12.1f  %s", v.name, v.first, v.last, v.slope_per_min, v.fit_growth, v.limit, v.ok ? "ok" : "GROWING")
end
puts "\nworkload: " + COUNTERS.merge(cut_sockets: FACTORY.cut).sort.map {|k, v| "#{k}=#{v}"}.join(" ")

if first_tally && last_tally
  diff = (first_tally.keys | last_tally.keys).map {|name| [name, last_tally[name] - first_tally[name]]}.reject {|_, d| d.zero?}
  puts "\nlargest object-count changes between the first post-warm-up sample and the last (class: delta):"
  diff.sort_by {|_, d| -d.abs}.first(15).each {|name, d| puts format("  %-60s %+d", name, d)}
  kafka = diff.select {|name, _| name.start_with?("Async::Kafka")}.sort_by {|_, d| -d.abs}.first(10)
  puts "Async::Kafka classes: " + (kafka.empty? ? "no change" : kafka.map {|n, d| "#{n.delete_prefix("Async::Kafka::")} #{format("%+d", d)}"}.join(", "))
end

if first_tasks && last_tasks
  task_diff = (first_tasks.keys | last_tasks.keys).map {|name| [name, last_tasks[name] - first_tasks[name]]}.reject {|_, d| d.zero?}
  puts "live Async::Task by annotation, first -> last post-warm-up sample: " +
    (task_diff.empty? ? "no change" : task_diff.sort_by {|_, d| -d.abs}.first(10).map {|n, d| "#{n.inspect} #{format("%+d", d)}"}.join(", "))
end

puts "finished but still reachable Async::Task by annotation: " +
  (finished.empty? ? "none" : finished.sort_by {|_, n| -n}.first(8).map {|name, n| "#{name.inspect} #{n}"}.join(", "))
referrers.each_with_index {|holders, i| puts "  referenced by (sample #{i + 1}): #{holders}"}

failed = verdicts.reject(&:ok)
# The workload must keep making progress through the measured window (a stalled client would look leak-free):
# each of these counters has to grow between the start of the last quarter of the window and its end. A broker
# outage is shorter than a quarter of the window.
stalled = %w[delivered processed member_consumed].select do |counter|
  window.last[counter] <= window[[window.size - [window.size / 4, 1].max - 1, 0].max][counter]
end
if COUNTERS[:delivered].zero? || COUNTERS[:processed].zero? || stalled.any?
  warn "soak: FAIL: the workload stalled (delivered=#{COUNTERS[:delivered]} processed=#{COUNTERS[:processed]}; no progress in the last quarter of the window: #{stalled.join(", ").then {|names| names.empty? ? "-" : names}})"
  exit 1 unless ENV["SOAK_NO_FAIL"] == "1"
end
if failed.any?
  warn "soak: FAIL: growing after the warm-up: #{failed.map(&:name).join(", ")}"
  exit 1 unless ENV["SOAK_NO_FAIL"] == "1"
else
  puts "\nsoak: PASS"
end
