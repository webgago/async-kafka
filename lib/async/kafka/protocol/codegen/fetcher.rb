# frozen_string_literal: true

require "net/http"
require "fileutils"
require "uri"
require_relative "apis"

module Async
  module Kafka
    module Protocol
      module Codegen
        # Downloads the message definitions as plain data files. Nothing downloaded is ever executed.
        class Fetcher
          def initialize(tag:, cache_dir:, out: $stdout)
            @tag = tag
            @dir = File.join(cache_dir, tag)
            @out = out
          end

          attr_reader :dir

          def fetch_all(files = Codegen.schema_files)
            FileUtils.mkdir_p(@dir)
            files.each do |file|
              body = get(URI("#{SOURCE_BASE}/#{@tag}/#{SOURCE_PATH}/#{file}"))
              File.binwrite(File.join(@dir, file), body)
              @out.puts "fetched #{file}"
            end
          end

          private

          def get(uri, limit = 3)
            Net::HTTP.start(uri.host, uri.port, use_ssl: true, open_timeout: 15, read_timeout: 30) do |http|
              res = http.get(uri.request_uri)
              case res
              when Net::HTTPSuccess then res.body
              when Net::HTTPRedirection
                raise "too many redirects for #{uri}" if limit.zero?
                get(URI(res["location"]), limit - 1)
              else
                raise "GET #{uri} failed: #{res.code} #{res.message}"
              end
            end
          end
        end
      end
    end
  end
end
