# frozen_string_literal: true

require_relative "support"

describe "Generated message round trips" do
  M::REGISTRY.each_value do |entry|
    [entry[:request], entry[:response]].each do |klass|
      it "#{klass.name.split("::").last}: decode(encode(x)) == x for every valid version" do
        flexible_from = klass::FLEXIBLE_FROM
        klass::VALID_VERSIONS.each do |version|
          default = klass.new
          bytes = default.encode(version)
          expect(klass.decode(bytes, version)).to be == default

          (1..8).each do |seed|
            filled = ProtocolSupport::Filler.new(seed * 7919 + version).fill(klass, version, flexible_from)
            bytes = filled.encode(version)
            decoded = klass.decode(bytes, version)
            expect(decoded).to be == filled
            expect(decoded.encode(version)).to be == bytes
            expect(decoded.hash).to be == filled.hash
          end
        end
      end

      it "#{klass.name.split("::").last}: truncated input never decodes silently" do
        klass::VALID_VERSIONS.each do |version|
          bytes = ProtocolSupport::Filler.new(version).fill(klass, version, klass::FLEXIBLE_FROM).encode(version)
          next if bytes.empty?
          cut = bytes.byteslice(0, bytes.bytesize - 1)
          expect do
            klass.decode(cut, version)
          end.to raise_exception(Protocol::DecodeError)
        end
      end

      it "#{klass.name.split("::").last}: header versions are consistent with flexibility" do
        flexible_from = klass::FLEXIBLE_FROM
        klass::VALID_VERSIONS.each do |version|
          flexible = !flexible_from.nil? && version >= flexible_from
          if klass::KIND == :request
            expect(klass.header_version(version)).to be == (flexible ? 2 : 1)
            expected_response = klass::API_KEY == 18 ? 0 : (flexible ? 1 : 0)
            expect(klass.response_header_version(version)).to be == expected_response
          else
            expected = klass::API_KEY == 18 ? 0 : (flexible ? 1 : 0)
            expect(klass.header_version(version)).to be == expected
          end
        end
      end
    end
  end

  it "covers a meaningful number of classes and versions" do
    classes = M::REGISTRY.values.flat_map {|e| [e[:request], e[:response]]}
    expect(classes.size).to be == 48
    expect(classes.sum {|k| k::VALID_VERSIONS.size}).to be > 150
  end
end
