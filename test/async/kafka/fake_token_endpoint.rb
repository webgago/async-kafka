# frozen_string_literal: true

require "socket"
require "json"
require "uri"

# A minimal HTTP/1.1 token endpoint on a plain thread: the handler gets the request and returns [status, body] (a Hash
# body is sent as JSON) or :hang to never answer. Records every request.
class FakeTokenEndpoint
  Request = Struct.new(:method, :path, :headers, :body, keyword_init: true) do
    def form = URI.decode_www_form(body).to_h
  end

  attr_reader :requests, :port

  def initialize(handler, host: "127.0.0.1")
    @handler = handler
    @requests = []
    @mutex = Mutex.new
    @server = TCPServer.new(host, 0)
    @port = @server.addr[1]
    @threads = []
    @acceptor = Thread.new { accept_loop }
  end

  def url = "http://127.0.0.1:#{@port}/oauth2/token"

  def self.run(handler, **options)
    endpoint = new(handler, **options)
    yield endpoint
  ensure
    endpoint&.stop
  end

  def stop
    @server.close
    @acceptor.kill
    @threads.each(&:kill)
  end

  private

  def accept_loop
    loop do
      client = @server.accept
      @threads << Thread.new { serve(client) }
    end
  rescue IOError, Errno::EBADF
    nil
  end

  def serve(client)
    request_line = client.gets or return
    method, path, = request_line.split
    headers = {}
    while (line = client.gets) && line != "\r\n"
      key, value = line.split(":", 2)
      headers[key.downcase] = value.strip
    end
    body = client.read(headers["content-length"].to_i).to_s
    request = Request.new(method: method, path: path, headers: headers, body: body)
    @mutex.synchronize { @requests << request }
    result = @handler.call(request, @requests.size)
    return sleep(60) if result == :hang
    status, payload = result
    payload = JSON.generate(payload) unless payload.is_a?(String)
    client.write("HTTP/1.1 #{status} X\r\nContent-Type: application/json\r\nContent-Length: #{payload.bytesize}\r\nConnection: close\r\n\r\n#{payload}")
  rescue IOError, SystemCallError
    nil
  ensure
    client.close
  end
end
