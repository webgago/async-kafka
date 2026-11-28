# frozen_string_literal: true

require "async/kafka"

describe Async::Kafka do
  it "has a version number" do
    expect(Async::Kafka::VERSION).to be =~ /\A\d+\.\d+\.\d+\z/
  end
end
