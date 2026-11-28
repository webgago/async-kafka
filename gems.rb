# frozen_string_literal: true

source "https://rubygems.org"

gemspec

# The async-runner integration (lib/async/kafka/runner.rb) is optional and only tested when this group is installed
# (`bundle config set --local with runner`). 0.2.0 (job_id, ...) is not on rubygems yet; ASYNC_RUNNER_PATH points at a
# local checkout for development.
group :runner, optional: true do
  if ENV["ASYNC_RUNNER_PATH"]
    gem "async-runner", path: ENV["ASYNC_RUNNER_PATH"]
  else
    gem "async-runner", github: "webgago/async-runner"
  end
end
