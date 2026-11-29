# Optional: async-runner

`require "async/kafka/runner"` (the core gem does not depend on async-runner; it needs async-runner 0.2.0 or newer, which is not on RubyGems yet, so add it from GitHub, see below) adds
`consume` and `kafka_defaults` to the script DSL of [async-runner](https://github.com/webgago/async-runner).
The newest async-runner on RubyGems (0.1.2) does not have the `job_id` support that `consume` needs and fails when it
starts, so until 0.2.0 is released add the GitHub version to your `Gemfile`:

```ruby
gem "async-kafka"
gem "async-runner", github: "webgago/async-runner" # >= 0.2.0; the 0.1.x gems on RubyGems are too old
```

A script then looks like this:

```ruby
#!/usr/bin/env -S bundle exec async-runner run -f
require "async/kafka/runner"

kafka_defaults bootstrap_servers: ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
rescue_from(JSON::ParserError) {|error| logger.warn(error.message)}

run do
  consume "orders", group: "billing", static: true, commit: :batch, ordering: :partition do |message|
    process(message)
  end
end
```

`consume` takes the group as `group:` (or `group_id:`, as in the core API). `kafka_defaults` checks its option names
when it is called (a misspelling raises `ConfigError` with a "did you mean" hint). Unlike the core, where `on_error:`
defaults to `:raise`, the runner's default is the job's `rescue_from` handlers (and an error none of them matches
stops the instance like `:raise` does); `on_error:` in `consume` or `kafka_defaults` overrides it.

Each instance builds its consumer inside `run`; `job_id` makes the client id `<group>-<job_id>` (and with `static:
true` the static instance id, so a restart keeps its partitions). `-j/--jobs` bounds the concurrent handlers per
instance (the dispatcher blocks while all slots are taken). A handler exception goes to the job's `rescue_from` (the runner's default `on_error:`; the core default is `:raise`,
and an explicit `on_error:` or `kafka_defaults on_error:` replaces it):
when one matches the message counts as handled and its offset advances; otherwise the instance stops after
the graceful drain, `consume` raises, the runner exits with 1 and the message is redelivered by the next run.
SIGINT/SIGTERM cancel the `run` block; `consume` drains, commits and leaves the group in its `ensure`, and only then
do `rescue_from Interrupt` handlers see the signal. Works with `--forked`, `--threaded`, `--hybrid` and `--restart`.

Switching the commit mode: the `commit:` option, or `ASYNC_KAFKA_COMMIT=batch|message` in the environment, which is
honoured only when the script passes no `commit:` itself (`kafka_defaults commit:` counts as a default, the variable
wins over it). A `--commit` flag on the runner command line would need a change in async-runner. Bootstrap servers:
`bootstrap_servers:`, `kafka_defaults`, or `KAFKA_BOOTSTRAP_SERVERS`. Run it with `bundle exec async-runner run --count 2 --jobs 10 -f examples/consume.rb` (or `./examples/consume.rb`, whose shebang
(`env -S`: required on Linux, which passes the whole line as one argument without it) does the same, but `--count` then defaults to the number of CPUs: one instance per core, so pass the flags when
you want fewer). With `static: true` an instance that stops does not leave the group: its partitions wait for its
return, or for `session_timeout` (45 s by default), so changing `--count` between runs shows up as idle partitions for
that long. See `examples/consume.rb` (runner) and `examples/consume_standalone.rb` (core API; it turns SIGTERM
into the Interrupt that triggers the graceful shutdown). The runner gem is an optional bundler group for the tests:
`bundle config set --local with runner && bundle install` (`ASYNC_RUNNER_PATH=/path` uses a local checkout).
