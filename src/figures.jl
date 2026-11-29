# Figure interface. The functions are declared and documented here and
# implemented by the package extension MarketTickStreamerMakieExt, which
# loads once CairoMakie is loaded; the package itself carries no plotting
# dependency.

"""
    tick_theme() -> Theme

Publication defaults: Computer Modern fonts, 26 pt labels over 22 pt ticks,
boxed axes with 1.5-wide spines, inward ticks, no minor ticks, faint dashed
gray grid, 3-wide data lines, frameless horizontal legends.

Implemented by the CairoMakie extension: `using CairoMakie` first.
"""
function tick_theme end

"""
    session_figure(trades; tz = tz"America/New_York",
                   non_price = NON_PRICE_CONDITIONS,
                   price_unit = "USD", size_unit = "shares") -> Figure

Build the 2×2 diagnostic figure for one symbol's single-day ticks:

- price path over exchange-local time (`HH:MM` axis, min–max decimated),
  drawn from the prints that [`price_forming`](@ref) admits under `non_price`,
  with the admitted share annotated,
- activity (trades per minute, every print),
- inter-arrival time survival function `P(Δt ≥ x)` over the positive gaps
  (log-log, ticks at powers of ten), with their median and the share of zero
  gaps (prints sharing a timestamp) annotated,
- trade-size survival function `P(S ≥ s)` with a Hill tail exponent.

`trades` must be non-empty and single-symbol (as produced by the grouping in
[`save_session_figures`](@ref)); they are sorted internally by exchange time.
`price_unit` and `size_unit` name the units on the price and size axes; the
provider knows them ([`ProviderSpec`](@ref)).

Implemented by the CairoMakie extension: `using CairoMakie` first.
"""
function session_figure end

"""
    overview_figure(symbol, days; tz = tz"America/New_York",
                    non_price = NON_PRICE_CONDITIONS,
                    session = (9.5, 16.0),
                    price_unit = "USD", size_unit = "shares") -> Figure

Multi-day diagnostic figure for one symbol from per-day processed tables
(`days` is a vector of `(date, DataFrame)` pairs, sorted internally by date):

- price path on a concatenated *trading-time* axis: the sessions one after
  the other, overnight gaps and the prints outside `session` left out, drawn
  from the prints that [`price_forming`](@ref) admits under `non_price`.
  About a dozen days are labeled at their centers, and session boundaries
  are dashed up to a month of days,
- day × session-minute activity heatmap, with the same day labels,
- pooled intra-session inter-arrival survival function `P(Δt ≥ x)` over the
  positive gaps between the prints inside `session`, all of them, where the
  price path draws those that `price_forming` admits (all of a session's
  prints when it has none such), with the share of zero gaps annotated (overnight gaps
  excluded by construction, since they would contaminate the waiting-time
  tail; with a 24-hour `session` midnight is not a boundary, and the wait
  across it is kept whenever the next calendar day is present),
- pooled trade-size survival function `P(S ≥ s)` over the same prints, with
  a Hill tail exponent.

`session` is the venue's regular session as exchange-local hours
`(open, close)`, `0 <= open < close <= 24`; it selects the prints of the price
path and of the two pooled panels, sets the width of a day on the concatenated
axis, and spans the activity heatmap, whose minute bins are counted from
`open` and take in the prints up to half a minute past either end when the
session lasts a whole number of minutes. The default is the US equity session; a venue that never
closes takes `(0.0, 24.0)`. `price_unit`
and `size_unit` name the units on the price and size axes. All three are
properties of the venue and come with its [`ProviderSpec`](@ref).

Implemented by the CairoMakie extension: `using CairoMakie` first.
"""
function overview_figure end

"""
    save_session_figures(raw_paths, out_dir;
                         formats = ("pdf", "png"), tz = tz"America/New_York",
                         min_trades = 10,
                         price_unit = "USD", size_unit = "shares",
                         non_price = NON_PRICE_CONDITIONS) -> Vector{String}

Render one diagnostic figure per (symbol, trading day) found in the raw
NDJSON `raw_paths`, saved as `out_dir/SYMBOL_YYYY-MM-DD.pdf|png` (safesave:
the new figure takes the canonical name, a displaced one is kept as `_#N`).
Groups with fewer than `min_trades` ticks are skipped with an `@info`
(distribution panels are meaningless). PNG output is written at
`px_per_unit = 4`. Returns the files written.

`non_price` is the sale-condition table of the price-forming population,
forwarded to the figure.

Implemented by the CairoMakie extension: `using CairoMakie` first.
"""
function save_session_figures end

"""
    save_overview_figures(processed_dir, out_dir;
                          symbols = nothing, from = nothing, to = nothing,
                          formats = ("pdf", "png"), tz = tz"America/New_York",
                          session = (9.5, 16.0), min_days = 2,
                          price_unit = "USD", size_unit = "shares",
                          non_price = NON_PRICE_CONDITIONS) -> Vector{String}

Render one multi-day [`overview_figure`](@ref) per symbol from the processed
tree (`processed_dir/SYMBOL/YYYY-MM-DD.csv|.arrow`; safesave `_#N` backups
and `.partial` files are ignored: the base file per day is authoritative
and always the newest). `symbols`, `from`, and `to` restrict the sweep.
Output: `out_dir/SYMBOL_<from>_<to>.pdf|png` (safesave). Days are loaded one
symbol at a time, and a symbol's whole selection is held in memory together:
`from` and `to` bound it. A symbol with fewer than `min_days` day files in the
selection is skipped. `session` is passed to [`overview_figure`](@ref).

`non_price` is the sale-condition table of the price-forming population,
forwarded to the figure.

Implemented by the CairoMakie extension: `using CairoMakie` first.
"""
function save_overview_figures end

const _FIGURE_FUNCTIONS = (
    tick_theme,
    session_figure,
    overview_figure,
    save_session_figures,
    save_overview_figures,
)
