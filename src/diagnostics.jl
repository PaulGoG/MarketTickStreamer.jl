# Numerics behind the diagnostic figures, free of any plotting dependency:
# survival functions, decimation, the Hill tail estimator, number and duration
# formatting, exchange-local clock arithmetic. The figures themselves live in
# the CairoMakie package extension.

# Exchange-local hour-of-day (fractional) of a ns epoch timestamp.
function _local_hour(ns::Int64; tz::TimeZone)
    zdt = astimezone(ZonedDateTime(ns_to_datetime(ns), tz"UTC"), tz)
    return Dates.value(Dates.Time(DateTime(zdt))) / 3.6e12
end

_hhmm(h::Real) = (m = round(Int, 60h); @sprintf("%02d:%02d", m ÷ 60, m % 60))

# HH:MM ticks over an exchange-local hour span (domain time format).
function _hhmm_ticks(lo::Real, hi::Real)
    span = hi - lo
    step =
        span > 16 ? 4.0 :
        span > 8 ? 2.0 : span > 3.5 ? 1.0 : span > 1.5 ? 0.5 : span > 0.7 ? 0.25 : 1 / 12
    x_first = ceil(lo / step) * step
    vals = collect(x_first:step:hi)
    return (vals, _hhmm.(vals))
end

# Empirical survival function P(X ≥ x) of the positive samples, at their
# distinct values in ascending order, ready for log-log axes. Tied samples
# collapse onto one point, so on discrete data (trade sizes, quantized
# timestamps) every abscissa carries one probability. Zeros have no place on
# a logarithmic axis: the probabilities are conditional on X > 0, and a
# caller that drops zeros this way states their share.
function _ccdf(xs::Vector{Float64})
    pos = sort!(filter(>(0.0), xs))
    n = length(pos)
    x = Float64[]
    p = Float64[]
    i = 1
    while i <= n
        v = pos[i]
        push!(x, v)
        push!(p, (n - i + 1) / n)
        while i <= n && pos[i] == v
            i += 1
        end
    end
    return x, p
end

# Deterministic point thinning that preserves the tail: uniform stride over
# the body plus the last `tail` points, so million-tick CCDFs stay
# vector-light without visible change.
function _thin(
    xs::Vector{Float64},
    ys::Vector{Float64};
    cap::Integer = 3000,
    tail::Integer = 300,
)
    n = length(xs)
    n <= cap && return xs, ys
    stride = cld(n, cap - tail)
    idx = sort!(unique(vcat(1:stride:n, (n-tail+1):n)))
    return xs[idx], ys[idx]
end

# Min-max decimation per x-bin: preserves envelopes (spikes survive) while
# bounding a day's price path to ~2 * nbins points.
function _decimate_minmax(x::Vector{Float64}, y::Vector{Float64}; nbins::Integer = 400)
    length(x) <= 2nbins && return x, y
    lo, hi = extrema(x)
    edges = range(lo, hi; length = nbins + 1)
    xo = Float64[]
    yo = Float64[]
    i = 1
    for b in 1:nbins
        r = searchsortedlast(x, edges[b+1])
        r < i && continue
        seg = i:r
        jmin = seg[argmin(@view y[seg])]
        jmax = seg[argmax(@view y[seg])]
        for j in sort!([jmin, jmax])
            push!(xo, x[j])
            push!(yo, y[j])
        end
        i = r + 1
    end
    return xo, yo
end

"""
    _tail_fit(x; frac = 0.1) -> Union{Nothing,NamedTuple}

Hill estimator of the tail exponent `α` in `P(X > x) ∝ x^(-α)` above the
threshold `u = x₍ₙ₋ₖ₎` of the ascending-sorted positive samples `x`, with `k`
the top `frac` of the sample and at least 30:

    α̂ = m / Σ ln(xᵢ / u)  over the m samples xᵢ > u,    σ_stat = α̂ / √m.

On continuous data `m = k` and this is the maximum-likelihood estimator of a
Pareto tail above `u` ([Hill 1975](https://doi.org/10.1214/aos/1176343247)).
Samples equal to `u` are left out: a tie adds `ln 1 = 0` to the sum while
counting in `k`, and trade sizes, with their mass at round lots, would have
`α̂` inflated by the share of ties. A least-squares line through the log-log
survival function is not a substitute: its points are cumulative and
therefore strongly correlated, so the slope is biased and its regression
standard error is too small by a large factor
([Clauset, Shalizi & Newman 2009](https://doi.org/10.1137/070710111)).

`σ_stat` is the asymptotic standard error of an exact Pareto tail. An
empirical tail is not one, and the estimate moves with the threshold by far
more than `σ_stat` (on a liquid US equity day, from 1.16 to 1.29 between the
top 10 % and the top 5 % of sizes, with `σ_stat` = 0.004). The returned `σ`
therefore adds, in quadrature, `σ_threshold`: the larger of the two shifts of
`α̂` when the tail fraction is halved and when it is doubled. The term is
zero when both alternatives select the same samples as `frac` does (fewer
than about 150 samples, or one tied value spanning the three ranks), and `σ`
is then statistical only; below about 300 samples only the doubled fraction
can differ. On an exact Pareto sample the term is not zero but sampling noise
between the nested estimates, which makes `σ` about 1.5 times the
statistical error. The sizes above the threshold are still discrete: on
whole-share sizes `α̂` is low by a relative `α̂ / 2u` or so (0.6 % at a
threshold of 100 shares, 6 % at 10), and by more where sizes cluster on
round lots. The value is a diagnostic of tail weight, not a measurement of a
power law.

Returns `(; α, σ, σ_stat, σ_threshold)`, or `nothing` for fewer than 50
samples, for fewer than 30 above the threshold, or for a tail spanning less
than a factor of two.
"""
function _tail_fit(x::Vector{Float64}; frac::Real = 0.1)
    fit = _hill(x, frac)
    fit === nothing && return nothing
    σ_threshold = 0.0
    for f in (frac / 2, 2frac)
        other = _hill(x, f)
        other === nothing && continue
        σ_threshold = max(σ_threshold, abs(other.α - fit.α))
    end
    return (;
        α = fit.α,
        σ = hypot(fit.σ, σ_threshold),
        σ_stat = fit.σ,
        σ_threshold = σ_threshold,
    )
end

# The Hill estimate over the samples above the threshold at the top `frac`,
# and its asymptotic standard error.
function _hill(x::Vector{Float64}, frac::Real)
    n = length(x)
    n < 50 && return nothing
    k = min(n - 1, max(30, round(Int, frac * n)))
    threshold = x[n-k]
    (threshold > 0 && x[n] >= 2threshold) || return nothing
    above = searchsortedlast(x, threshold) + 1      # first sample past the ties
    m = n - above + 1
    m >= 30 || return nothing
    α = m / sum(log(x[i] / threshold) for i in above:n)
    return (α = α, σ = α / sqrt(m))
end

# The share of zero gaps as an annotation, or `nothing` when there are none.
# A logarithmic axis cannot show them, and the survival function and the
# median leave them out.
function _zero_gap_note(dts::Vector{Float64})
    n_zero = count(==(0.0), dts)
    n_zero == 0 && return nothing
    pct = round(100 * n_zero / length(dts); digits = 1)
    share = pct >= 10 ? string(round(Int, pct)) : pct >= 0.1 ? string(pct) : "< 0.1"
    return "Zero gaps (excluded): $share %"
end

# Value and uncertainty to the same number of decimals, set by the leading
# digit of the uncertainty and capped at three: 1.429 ± 0.004, 1.87 ± 0.07.
function _value_pm(value::Real, σ::Real)
    decimals = clamp(-floor(Int, log10(σ)), 0, 3)
    return _fixed(value, decimals), _fixed(σ, decimals)
end

# Fixed-point rendering with exactly `decimals` digits after the point;
# `round` alone drops trailing zeros ("1.4" for 1.40).
function _fixed(v::Real, decimals::Integer)
    decimals == 0 && return string(round(Int, v))
    str = string(round(Float64(v); digits = decimals))
    i = something(findfirst('.', str), length(str))
    return str * "0"^(decimals - (length(str) - i))
end

# A duration to three significant digits, in the SI-prefixed unit that keeps
# the rendered value between 1 and 1000. The unit is chosen after rounding, so
# 0.99996 s reads "1 s" where `%.3g` of 999.96 would print "1e+03 ms"; from
# 1000 s on the seconds are printed whole.
function _si_seconds(x::Real)
    r = round(Float64(x); sigdigits = 3)
    r >= 1000 && return string(round(Int, r), " s")
    for (scale, unit) in ((1.0, "s"), (1e-3, "ms"), (1e-6, "μs"))
        r >= scale && return @sprintf("%.3g %s", r / scale, unit)
    end
    return @sprintf("%.3g ns", r / 1e-9)
end

# Space-grouped thousands for in-axis count annotations.
_count_note(n::Integer) = replace(string(n), r"(?<=\d)(?=(\d{3})+$)" => " ")

# `price_forming` for one row of a processed table, where the condition list
# is stored joined by '|' and reads back as a string, an empty list as the
# empty string.
function _row_price_forming(tape, conditions, non_price::AbstractDict)
    (ismissing(tape) || ismissing(conditions)) && return true
    excluded = get(non_price, string(tape), nothing)
    excluded === nothing && return true
    return !any(c -> c in excluded, eachsplit(string(conditions), '|'))
end

"""
    _within_session(days, session; tz) -> Vector{Tuple{Date,DataFrame}}

The per-day processed tables `(date, DataFrame)` restricted to the prints whose
exchange-local hour lies in `[open, close]` of `session`, in fractional hours on
the calendar `tz`, both bounds included. The selected rows are copied and the
input tables are left unchanged. A session covering the whole day, `open <= 0`
and `close >= 24`, returns `days` itself, without a copy. A day without a print
inside the session is kept, with an empty table.
"""
function _within_session(
    days::AbstractVector{<:Tuple{Date,DataFrame}},
    session::Tuple{<:Real,<:Real};
    tz::TimeZone,
)
    session_open, session_close = session
    (session_open <= 0 && session_close >= 24) && return days
    selected = Tuple{Date,DataFrame}[]
    for (date, df) in days
        inside =
            Bool[session_open <= _local_hour(ns; tz) <= session_close for ns in df.time_ns]
        push!(selected, (date, df[inside, :]))
    end
    return selected
end

"""
    _pooled_gaps(days; continuous) -> (gaps, excluded, pooled)

Waiting times [s] pooled over per-day processed tables `(date, DataFrame)`,
sorted by date, with the number of gaps between pooled days that were left
out and the number of days pooled.

Within a day every gap counts. Between two days the gap spans a closure and
is not a waiting time of the arrival process, so it is dropped. On a venue
that never closes (`continuous = true`) midnight is not a boundary: the wait
across it is kept whenever the next calendar day is present, and only gaps
across missing days are dropped.

A day without a print is not pooled and bounds no gap: the two days on
either side of it are separated by one gap, which is left out, also on a
venue that never closes.
"""
function _pooled_gaps(days::AbstractVector{<:Tuple{Date,DataFrame}}; continuous::Bool)
    gaps = Float64[]
    bridged = 0
    pooled = 0
    for (i, (date, df)) in enumerate(days)
        isempty(df.time_ns) && continue
        pooled += 1
        t = sort(df.time_ns)
        append!(gaps, diff(t) ./ NS_PER_SEC)
        (continuous && i < length(days)) || continue
        next_date, next_df = days[i+1]
        (next_date == date + Day(1) && !isempty(next_df.time_ns)) || continue
        push!(gaps, (minimum(next_df.time_ns) - t[end]) / NS_PER_SEC)
        bridged += 1
    end
    return gaps, max(pooled - 1, 0) - bridged, pooled
end

"""
    _pooling_note(pooled, excluded; continuous) -> String

The annotation of the overview's waiting-time panel: the days pooled and the
gaps between them that were left out, as [`_pooled_gaps`](@ref) counts both.
On a venue that never closes (`continuous = true`) the units are days and the
gaps left out lie across missing days; otherwise they are sessions and the
closures between them.
"""
function _pooling_note(pooled::Integer, excluded::Integer; continuous::Bool)
    if excluded == 0
        pooled == 1 && return continuous ? "1 day pooled" : "1 session pooled"
        return "$pooled contiguous days pooled"
    end
    gaps = excluded == 1 ? "gap" : "gaps"
    continuous && return "$pooled days pooled; $excluded $gaps across missing days excluded"
    return "$pooled sessions pooled; $excluded between-session $gaps excluded"
end
