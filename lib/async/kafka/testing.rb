# frozen_string_literal: true

# Test doubles for code that uses async-kafka, so handlers and producing code can be tested without a broker.
# Not loaded by `require "async/kafka"`; opt in with
#
#   require "async/kafka/testing"
#
# * Async::Kafka::Testing::Consumer: an in-memory consumer for `Processor.new(topics, consumer: ...)`.
# * Async::Kafka::Testing::Producer: records what is produced.
#
# API status: experimental. The classes and methods documented in docs/processing.md ("Testing your handlers") are
# meant to stay, but they may still change in a minor release while real use shapes them.
require_relative "../kafka"
require_relative "testing/consumer"
require_relative "testing/producer"
