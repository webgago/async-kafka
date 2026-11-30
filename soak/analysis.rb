# frozen_string_literal: true

# Trend analysis of the soak samples; no Kafka needed (unit-tested in test/soak_analysis.rb).
module Soak
  module Analysis
    module_function

    # Least-squares slope of values over times, in value units per time unit (0.0 for fewer than two points).
    def slope(times, values)
      n = times.size
      return 0.0 if n < 2
      mt = times.sum.to_f / n
      mv = values.sum.to_f / n
      den = times.sum {|t| (t - mt)**2}
      return 0.0 if den.zero?
      times.zip(values).sum {|t, v| (t - mt) * (v - mv)} / den
    end

    def median(values)
      sorted = values.sort
      return 0 if sorted.empty?
      mid = sorted.size / 2
      sorted.size.odd? ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2.0
    end

    # Median of the first and of the last quarter of the series (at least one sample each): robust to the sawtooth
    # that periodic churn (members joining and leaving) puts on every count.
    def quarters(values)
      q = [values.size / 4, 1].max
      [median(values.first(q)), median(values.last(q))]
    end

    # One verdict for one series. `values` are the post-warm-up samples at `times` (seconds). The series fails when
    # its last-quarter median exceeds its first-quarter median by more than `slack_abs` (a constant) AND more than
    # `slack_pct` percent of the first-quarter median; the fitted slope (per minute) and the fitted growth over the
    # window are reported either way. Requiring the quarter medians to agree keeps a noisy fit from failing the run.
    Verdict = Struct.new(:name, :first, :last, :slope_per_min, :fit_growth, :limit, :ok, keyword_init: true)

    def judge(name, times, values, slack_abs:, slack_pct:)
      first, last = quarters(values)
      per_min = slope(times, values) * 60
      span = times.empty? ? 0 : times.last - times.first
      limit = slack_abs + first * slack_pct / 100.0
      Verdict.new(name: name, first: first, last: last, slope_per_min: per_min, fit_growth: per_min * span / 60.0,
        limit: limit, ok: (last - first) <= limit)
    end
  end
end
