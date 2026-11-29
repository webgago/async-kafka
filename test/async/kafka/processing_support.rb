# frozen_string_literal: true

require_relative "group_support"

PT_NOW = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}

# A processor on the fake cluster. Defaults are the group test timings; commit_interval is short so :batch tests are quick.
def pt_processor(broker, name = "p1", topics = ["t"], **options)
  CK::Processor.new(topics, bootstrap_servers: broker.address, **gt_options(client_id: name, **options))
end

# Starts `processor.run` in a task of its own; returns the task (its result is the stats or the raised error).
def pt_start(processor, &handler)
  Async::Task.current.async(annotation: "processor under test") do
    processor.run(&handler)
  rescue StandardError => e
    e
  end
end

def pt_fill(broker, counts, topic: "t", key: nil)
  counts.each do |partition, n|
    records = Array.new(n) {|i| key ? {key: key.call(partition, i), value: "#{partition}:#{i}"} : "#{partition}:#{i}"}
    gt_append(broker, topic, partition, records)
  end
end

def pt_offsets(coordinator, group = "g") = coordinator.group(group).offsets

# Commits the fake coordinator saw, as [[client, [[topic, partition, offset], ...]], ...].
def pt_commits(events) = events.select {|e| e[0] == :commit}.map {|e| [e[1], e[2]]}

# A handler that sleeps (random, seeded) and records what overlapped: `events` (:start/:finish with partition and
# offset), the highest number of concurrently running handlers overall and per partition/key, and finish order.
class PtProbe
  attr_reader :events, :max_active, :max_per_partition, :max_per_key, :finished

  def initialize(delay: 0.004, seed: 1, &after)
    @delay = delay
    @random = Random.new(seed)
    @events = []
    @finished = []
    @active = 0
    @max_active = 0
    @per_partition = Hash.new(0)
    @max_per_partition = 0
    @per_key = Hash.new(0)
    @max_per_key = 0
    @after = after
  end

  def to_proc = method(:call).to_proc

  def call(message)
    tp = message.partition
    key = [tp, message.key]
    @events << [:start, tp, message.offset]
    @active += 1
    @per_partition[tp] += 1
    @per_key[key] += 1
    @max_active = [@max_active, @active].max
    @max_per_partition = [@max_per_partition, @per_partition[tp]].max
    @max_per_key = [@max_per_key, @per_key[key]].max
    pause = @delay.respond_to?(:call) ? @delay.call(message) : @random.rand * @delay
    sleep(pause) if pause.positive?
    @after&.call(message)
  ensure
    @active -= 1
    @per_partition[tp] -= 1
    @per_key[key] -= 1
    @events << [:finish, tp, message.offset]
    @finished << [tp, message.offset]
  end

  def finished_by_partition = @finished.group_by(&:first).transform_values {|list| list.map(&:last)}
  def count = @finished.size
end

# Collects what a processor logs.
class PtLogger
  attr_reader :lines

  def initialize = @lines = []

  %i[debug info warn error].each do |level|
    define_method(level) {|*args| @lines << [level, *args]}
  end

  def at(level) = @lines.select {|l| l[0] == level}
end
