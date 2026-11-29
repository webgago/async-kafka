# frozen_string_literal: true

$LOAD_PATH.unshift(File.expand_path("../lib", __dir__))

namespace :docs do
  desc "Generate docs/OPTIONS.md from the option schemas (a test fails when the checked-in file is out of date)"
  task :options do
    require "async/kafka/options_reference"
    File.write(File.expand_path("../docs/OPTIONS.md", __dir__), Async::Kafka::OptionsReference.markdown)
  end
end
