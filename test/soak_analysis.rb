# frozen_string_literal: true

require_relative "../soak/analysis"

describe Soak::Analysis do
  it "fits a slope per time unit" do
    expect(Soak::Analysis.slope([0, 10, 20, 30], [5, 15, 25, 35])).to be == 1.0
  end

  it "passes a flat, sawtooth series" do
    times = (0...40).map {|i| i * 10}
    values = times.each_index.map {|i| 100 + (i % 4 == 0 ? 8 : 0)}
    verdict = Soak::Analysis.judge("connections", times, values, slack_abs: 4, slack_pct: 0)
    expect(verdict.ok).to be == true
  end

  it "fails a series that keeps growing" do
    times = (0...40).map {|i| i * 10}
    values = times.each_index.map {|i| 1000 + i * 50}
    verdict = Soak::Analysis.judge("heap_live_slots", times, values, slack_abs: 0, slack_pct: 10)
    expect(verdict.ok).to be == false
    expect(verdict.slope_per_min).to be > 0
  end
end
