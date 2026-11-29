# Optional: async-runner

[async-runner](https://github.com/webgago/async-runner) runs a script as one or more instances (`--count`), in forked
processes or threads. `require "async/kafka/runner"` adds `consume` and `kafka_defaults` to its script DSL. Read
this guide when you want to run consumers as a service under async-runner.

The core gem does not depend on async-runner.

## Installation

You need async-runner 0.2.0 or newer. It is not on RubyGems yet, and the newest release there (0.1.2) lacks the `job_id`
support that `consume` needs, so it fails when it starts. Until 0.2.0 is released, add the GitHub version to your
`Gemfile`:

```ruby
gem "async-kafka"
gem "async-runner", github: "webgago/async-runner" # >= 0.2.0; the 0.1.x gems on RubyGems are too old
```

## A script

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

Run it with:

```sh
bundle exec async-runner run --count 2 --jobs 10 -f examples/consume.rb
```

You can also run `./examples/consume.rb`. Its shebang uses `env -S`, which Linux needs because it passes the whole line
as one argument otherwise. In that case `--count` defaults to the number of CPUs, one instance per core, so pass the flags
when you want fewer.

`examples/consume.rb` is the runner version of this script. `examples/consume_standalone.rb` is the same with the core
API. It turns SIGTERM into the `Interrupt` that triggers the graceful shutdown.

## Options

`consume` takes the group as `group:` or `group_id:`, as in the core API.

`kafka_defaults` checks its option names when it is called. A misspelling raises `ConfigError` with a "did you mean"
hint.

Bootstrap servers come from `bootstrap_servers:`, from `kafka_defaults`, or from `KAFKA_BOOTSTRAP_SERVERS`, in that
order.

## Instances and jobs

Each instance builds its consumer inside `run`. `job_id` makes the client id `<group>-<job_id>`. With `static: true` it
also makes the static instance id, so a restarted instance keeps its partitions.

`-j` or `--jobs` bounds the concurrent handlers per instance. The dispatcher blocks while all slots are taken.

With `static: true`, an instance that stops does not leave the group. Its partitions wait for its return, or for
`session_timeout` (45 s by default). Changing `--count` between runs therefore shows up as idle partitions for that long.

## Errors and signals

The runner's default `on_error:` is the job's `rescue_from` handlers. The core default is `:raise`. An explicit
`on_error:` in `consume` or `kafka_defaults` replaces the runner's default.

- When a `rescue_from` handler matches, the message counts as handled and its offset advances.
- When none matches, the instance stops after the graceful drain, `consume` raises, the runner exits with 1 and the next
  run redelivers the message.

SIGINT and SIGTERM cancel the `run` block. `consume` drains, commits and leaves the group in its `ensure`. Only then do
`rescue_from Interrupt` handlers see the signal.

The runner modes `--forked`, `--threaded`, `--hybrid` and `--restart` all work.

## Switching the commit mode

Use the `commit:` option, or set `ASYNC_KAFKA_COMMIT=batch` or `ASYNC_KAFKA_COMMIT=message` in the environment.

The variable is honoured only when the script passes no `commit:` itself. A `kafka_defaults commit:` counts as a default,
so the variable wins over it. A `--commit` flag on the runner command line would need a change in async-runner.

## Testing

The runner gem is an optional bundler group for the tests of this repository:

```sh
bundle config set --local with runner && bundle install
```

`ASYNC_RUNNER_PATH=/path` uses a local checkout instead.
