# frozen_string_literal: true

require "tmpdir"
require "fileutils"
require "stringio"
require "async/kafka/protocol/codegen/errors_generator"

describe Async::Kafka::Protocol::Codegen::ErrorsGenerator do
  errors_java = <<~JAVA
    public enum Errors {
        UNKNOWN_TOPIC_OR_PARTITION(3, "This server does not host this topic-partition.", UnknownTopicOrPartitionException::new),
        INVALID_TOPIC_EXCEPTION(17, "The request attempted to perform an operation on an invalid topic.", InvalidTopicException::new);

        private static final Logger log = null;
    }
  JAVA

  def with_cache(errors_java, classes)
    Dir.mktmpdir do |cache|
      FileUtils.mkdir_p(File.join(cache, "t", "errors"))
      File.write(File.join(cache, "t", "Errors.java"), errors_java)
      classes.each {|name, parent| File.write(File.join(cache, "t", "errors", "#{name}.java"), "public class #{name} extends #{parent} {}\n")}
      output = File.join(cache, "codes.rb")
      yield Async::Kafka::Protocol::Codegen::ErrorsGenerator.new(tag: "t", cache_dir: cache, out: StringIO.new), output
    end
  end

  it "derives the retriable flag from the exception hierarchy" do
    classes = {"UnknownTopicOrPartitionException" => "InvalidMetadataException", "InvalidMetadataException" => "RetriableException",
               "InvalidTopicException" => "ApiException"}
    with_cache(errors_java, classes) do |generator, output|
      generator.generate(output)
      table = File.read(output)
      expect(table).to be =~ /"UNKNOWN_TOPIC_OR_PARTITION", 3, true,/
      expect(table).to be =~ /"INVALID_TOPIC_EXCEPTION", 17, false,/
    end
  end

  it "generates a named constant per code in Errors::Code" do
    classes = {"UnknownTopicOrPartitionException" => "InvalidMetadataException", "InvalidMetadataException" => "RetriableException",
               "InvalidTopicException" => "ApiException"}
    with_cache(errors_java, classes) do |generator, output|
      generator.generate(output)
      table = File.read(output)
      expect(table).to be =~ /module Code\b/
      expect(table).to be =~ /^\s+UNKNOWN_TOPIC_OR_PARTITION = 3$/
      expect(table).to be =~ /^\s+INVALID_TOPIC_EXCEPTION = 17$/
    end
  end

  it "refuses to write a table when an exception class is missing from the cache" do
    classes = {"InvalidTopicException" => "ApiException"}
    with_cache(errors_java, classes) do |generator, output|
      expect {generator.generate(output)}.to raise_exception(RuntimeError, message: be =~ /UnknownTopicOrPartitionException is missing/)
      expect(File.exist?(output)).to be == false
    end
  end

  it "refuses when a superclass in the chain is missing from the cache" do
    classes = {"UnknownTopicOrPartitionException" => "InvalidMetadataException", "InvalidTopicException" => "ApiException"}
    with_cache(errors_java, classes) do |generator, output|
      expect {generator.generate(output)}.to raise_exception(RuntimeError, message: be =~ /InvalidMetadataException is missing/)
    end
  end
end
