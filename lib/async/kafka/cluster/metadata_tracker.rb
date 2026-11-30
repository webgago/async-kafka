# frozen_string_literal: true

require "set"
require "async"
require "async/condition"

require_relative "../errors"
require_relative "../retry"
require_relative "../runtime"
require_relative "../waiting"

module Async
  module Kafka
    class Cluster
      # Keeps the metadata of topics fresh in the background, for everything that shares one Cluster. It owns three
      # things: how old each topic's metadata is (per topic, so a refresh of one topic never makes another look
      # young), which topics are known to be out of date, and one refresher fiber that fetches the out-of-date
      # ones, many callers at a time in one request, with backoff when a fetch fails.
      #
      #   tracker.watch(topics)                      # keep these renewed every `max_age`
      #   epoch = tracker.stale!(topics, sent_at: t) # "my request to these topics failed: fetch them again"
      #   tracker.wait(epoch, timeout: 5)            # or tracker.epoch_reached?(epoch)
      #
      # Epochs number the refresh rounds. `stale!` answers the number of the round whose result the caller needs;
      # `epoch_reached?(n)` is true once a round numbered n or later has succeeded. A failed round is retried as a
      # later round that still carries its topics, so reaching a later epoch means every earlier request was served.
      #
      # `sent_at` (a time on the tracker's clock) is when the failed request was sent. Metadata fetched by a round
      # that began after that already reflects whatever made the request fail, so such a topic is not made stale again:
      # a late response never makes fresh data stale. Without `sent_at` the topic always needs a new round.
      #
      # A transient failure (see Error#transient?) is retried quietly. Any other failure is retried too (with the
      # same backoff, which grows to its maximum), but is also handed to the callers waiting for the round that
      # failed: `wait` raises it. `subscribe` observes every round, successful or not. Everything the tracker needs
      # from outside is injected: `fetch` (called with the
      # topics of a round, in the refresher fiber), the `runtime` (clock, logger and the random source of the default `backoff`)
      # and `backoff`.
      class MetadataTracker
        BACKOFF_INITIAL = 0.1
        BACKOFF_MAXIMUM = 1.0

        # `fetch.call(topics)` fetches the metadata of an Array of topic names (it raises when that fails).
        # `max_age` is how old watched topics may get before they are fetched again. `seed` is `->(topic) {time}` for
        # topics whose metadata was fetched before the tracker met them (nil when unknown). `parent` is `-> {task}`:
        # where the refresher runs, resolved when it starts (default: the current task).
        def initialize(fetch:, max_age:, runtime: Runtime.default, backoff: nil, seed: nil, parent: nil)
          @fetch = fetch
          @max_age = max_age
          @clock = runtime.clock
          @backoff = backoff || Retry::Backoff.new(initial: BACKOFF_INITIAL, maximum: BACKOFF_MAXIMUM, random: runtime.random)
          @logger = runtime.logger
          @seed = seed
          @parent = parent
          @watched = Hash.new(0) # topic => number of watches (one per watcher: see #watch)
          @pending = Set.new # known to be out of date, not yet taken by a round
          @fetched_at = {} # topic => when the round that last fetched it began
          @started_at = {} # topic => when the latest round that covered it began
          @started_epoch = {} # topic => that round's number
          @rounds = 0 # rounds begun
          @completed = 0 # the highest round that succeeded
          @failures = 0 # consecutive failed rounds
          @retry_at = 0 # no round before this time (backoff)
          @failed_through = 0 # the last round whose failure was not transient and not yet followed by a success
          @failed_error = nil
          @last_error = nil # the error of the last failed round, transient or not
          @last_failed_round = 0
          @subscribers = []
          @in_flight = nil
          @dirty = false
          @closed = false
          @wake = Async::Condition.new
          @progress = Async::Condition.new
          @task = nil
        end

        attr_reader :max_age

        # Epoch of the latest round begun, and of the latest that succeeded.
        def epoch = @rounds
        def completed_epoch = @completed

        def watched = @watched.keys
        def watching?(topic) = @watched.key?(topic)
        def watchers(topic) = @watched[topic]
        def closed? = @closed
        def refreshing? = !@in_flight.nil?

        # True while a round that covers `topic` is in flight: whatever it fetches is newer than anything read before
        # now, so a caller that only has stale data to report need not ask for another round.
        def refreshing_topic?(topic) = !@in_flight.nil? && @in_flight.include?(topic)

        # Seconds since `topic` was last fetched by a round (or per `seed`), nil when never.
        def age(topic)
          fetched = @fetched_at[topic] || seeded(topic)
          fetched && @clock.call - fetched
        end

        # Keeps these topics renewed: any that is older than `max_age` (or has never been fetched) is fetched again
        # by the background refresher. Starts the refresher on first use. Watches are counted per topic: every
        # watcher calls `watch` once for the topics it needs and `unwatch` once for the same topics when it is done,
        # and a topic is renewed until the last watcher has gone (clients that share a Cluster never unwatch each
        # other's topics). A topic repeated in one call counts once.
        def watch(topics)
          topics.uniq.each {|topic| @watched[topic] += 1}
          nudge
          self
        end

        # Releases one watch of each topic; a topic nobody watches any more stops being renewed. Topics that are not
        # watched are ignored.
        def unwatch(topics)
          topics.uniq.each do |topic|
            next unless @watched.key?(topic)
            @watched.delete(topic) if (@watched[topic] -= 1) <= 0
          end
          nudge
          self
        end

        # The metadata of `topics` is out of date (a request to them failed, a leader moved). Returns the epoch to
        # wait for. Topics that a round which began after `sent_at` already covers are not marked again; the epoch is
        # then that round's, which is already reached when it has succeeded and is awaited when it is in flight.
        def stale!(topics, sent_at: nil)
          raise ClosedError, "metadata tracker is closed" if @closed
          needed = @completed
          marked = false
          topics.each do |topic|
            started = @started_at[topic]
            if sent_at && started && sent_at < started
              needed = [needed, @started_epoch[topic]].max
            else
              @pending << topic
              needed = @rounds + 1
              marked = true
            end
          end
          nudge if marked
          needed
        end

        def epoch_reached?(epoch) = epoch <= @completed

        # True at once when every topic was fetched less than `max_age` seconds ago (a refresh of another topic does
        # not count). Otherwise makes them stale and waits as `wait` does (same `timeout`, `until_failure`, errors and
        # result), so a caller that only needs "not older than" does not fetch what somebody just fetched, and fetches only the topics that are older.
        def ensure_fresh(topics, max_age: @max_age, timeout: nil, until_failure: false)
          old = topics.reject {|topic| (fetched = age(topic)) && fetched < max_age}
          return true if old.empty?
          wait(stale!(old), timeout: timeout, until_failure: until_failure)
        end

        # Blocks until `epoch` is reached; true then. False when `timeout` seconds pass first. Raises the error of a
        # failed round (not a transient one) that `epoch` was waiting for, and ClosedError when the tracker closes.
        # With `until_failure: true` it also returns false as soon as a round numbered `epoch` or later has failed
        # (whatever the error), for a caller that wants one attempt and not the tracker's retries; see #last_error.
        def wait(epoch, timeout: nil, until_failure: false)
          reached = Waiting.wait(@progress, timeout) do
            epoch <= @completed || @closed || (@failed_error && epoch <= @failed_through) ||
              (until_failure && epoch <= @last_failed_round)
          end
          return false unless reached
          return true if epoch <= @completed
          raise @failed_error if @failed_error && epoch <= @failed_through
          raise ClosedError, "metadata tracker closed" if @closed
          false
        end

        # The error of the last failed round (transient or not), nil after a round succeeded.
        def last_error = @last_error

        # Calls the block as `block.call(topics, error)` after every round, in the refresher fiber: `error` is nil
        # when the round succeeded (its metadata is then in the cluster's cache). A block that raises is logged and
        # does not stop the tracker. Returns the block, for #unsubscribe.
        def subscribe(&block)
          @subscribers << block
          block
        end

        def unsubscribe(block)
          @subscribers.delete(block)
          self
        end

        # Stops the refresher; waiters get ClosedError.
        def close
          return self if @closed
          @closed = true
          @pending.clear
          nudge
          @progress.signal
          task = @task
          @task = nil
          task&.stop unless task.equal?(Async::Task.current?)
          self
        end

        # Runs one round now if anything is due and the backoff allows, in the caller's fiber. Returns whether a
        # round ran. The refresher is this in a loop; it is public for tests and for callers that drive it by hand.
        def refresh_due
          topics = take_due(@clock.call)
          return false unless topics
          run_round(topics)
          true
        end

        # When (on the tracker's clock) something becomes due; nil when nothing ever will.
        def next_due
          return @retry_at if !@pending.empty? || !renewals(@clock.call).empty? # due, once the backoff is over
          renewal_time
        end

        private

        def seeded(topic) = @seed&.call(topic)

        def nudge
          return if @closed
          @dirty = true
          start_refresher
          @wake.signal
        end

        def start_refresher
          return if @task || @closed
          owner = @parent ? @parent.call : Async::Task.current
          @task = owner.async(annotation: "kafka metadata tracker", transient: true) {refresher}
        end

        def refresher
          until @closed
            # Let the callers that are running now finish asking, so that their topics go into one request.
            Async::Task.current.yield
            @dirty = false
            next if refresh_due
            due = next_due
            timeout = due && [due - @clock.call, 0].max
            Waiting.wait(@wake, timeout) {@dirty || @closed}
          end
        ensure
          @task = nil if @task.equal?(Async::Task.current?)
        end

        # The topics for the next round: everything stale plus watched topics that reached `max_age`; nil when the
        # backoff of a failed round is not over or nothing is due.
        def take_due(now)
          return nil if now < @retry_at
          topics = @pending | renewals(now)
          return nil if topics.empty?
          @pending.clear
          topics.to_a
        end

        def renewals(now)
          @watched.keys.select {|topic| (fetched = @fetched_at[topic] || seeded(topic)).nil? || now - fetched >= @max_age}
        end

        # When the first watched topic reaches `max_age` (nil when some is due already or none has a time).
        def renewal_time
          times = @watched.keys.filter_map {|topic| (fetched = @fetched_at[topic] || seeded(topic)) && fetched + @max_age}
          times.min
        end

        def run_round(topics)
          started = @clock.call
          epoch = @rounds += 1
          previous = topics.to_h {|topic| [topic, [@started_at[topic], @started_epoch[topic]]]}
          topics.each do |topic|
            @started_at[topic] = started
            @started_epoch[topic] = epoch
          end
          @in_flight = topics
          error = nil
          begin
            @fetch.call(topics)
          rescue StandardError => e
            error = e
            round_failed(topics, previous, epoch, e)
          else
            round_succeeded(topics, started, epoch)
          ensure
            @in_flight = nil
            @progress.signal
          end
          notify(topics, error)
        end

        def notify(topics, error)
          @subscribers.dup.each do |subscriber|
            subscriber.call(topics, error)
          rescue StandardError => e
            @logger.warn(self, "metadata tracker subscriber raised", e)
          end
        end

        def round_succeeded(topics, started, epoch)
          topics.each {|topic| @fetched_at[topic] = started}
          @completed = epoch if epoch > @completed
          @failures = 0
          @retry_at = 0
          @failed_error = nil
          @last_error = nil
        end

        # Nothing was fetched, so the round covers no request: the topics are as they were before it began, and are
        # asked for again once the backoff is over.
        def round_failed(topics, previous, epoch, error)
          previous.each do |topic, (at, ep)|
            if at then @started_at[topic] = at; @started_epoch[topic] = ep
            else @started_at.delete(topic); @started_epoch.delete(topic)
            end
          end
          @pending.merge(topics)
          @failures += 1
          @retry_at = @clock.call + @backoff.delay(@failures)
          @logger.debug(self, "metadata refresh failed", error)
          @last_error = error
          @last_failed_round = epoch
          unless error.is_a?(Error) && error.transient?
            @failed_error = error
            @failed_through = epoch
          end
        end
      end
    end
  end
end
