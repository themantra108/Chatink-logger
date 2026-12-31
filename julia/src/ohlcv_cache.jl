"""
Rolling Incremental OHLCV Cache (Pure Julia, zero external bloat).
- Persists trailing daily bars (`max_bars = 320`) in compact CSV format (`julia/out/ohlcv_cache.csv`).
- On daily evening runs, cached symbols with >= 220 bars only request `range = "1mo"` instead of
  `"15mo"`, cutting Yahoo Finance payload sizes by ~90%.
- Automatically detects >15% adjusted-close discontinuities on overlapping dates (splits/bonuses)
  and triggers a clean full refetch.
"""

const DEFAULT_OHLCV_CACHE_PATH = joinpath(REPO_ROOT, "julia", "out", "ohlcv_cache.csv")

"""
    merge_ohlcv(existing, fresh; max_bars = 320, split_tol_pct = 15.0) -> (series, reset_needed)

Merge newly fetched bars into an existing `OHLCVSeries`, deduplicating by date and keeping
the freshest bars. Returns `reset_needed = true` if overlapping closes drift by > `split_tol_pct`
(likely corporate action / split adjustment).
"""
function merge_ohlcv(
    existing::OHLCVSeries,
    fresh::OHLCVSeries;
    max_bars::Int = 320,
    split_tol_pct::Float64 = 15.0,
)
    isempty(existing) && return (series = fresh, reset_needed = false)
    isempty(fresh) && return (series = existing, reset_needed = false)

    # Check overlapping dates for split/bonus adjustment discontinuities
    ex_map = Dict{Date, Tuple{Float64, Float64, Float64, Float64, Float64}}()
    for i in eachindex(existing.dates)
        ex_map[existing.dates[i]] = (existing.open[i], existing.high[i], existing.low[i], existing.close[i], existing.volume[i])
    end
    for i in eachindex(fresh.dates)
        old = get(ex_map, fresh.dates[i], nothing)
        if old !== nothing && old[4] > 0.0 && fresh.close[i] > 0.0
            drift = abs(fresh.close[i] - old[4]) / old[4] * 100.0
            if drift > split_tol_pct
                return (series = fresh, reset_needed = true)
            end
        end
    end

    # Overlay fresh bars onto existing map
    for i in eachindex(fresh.dates)
        ex_map[fresh.dates[i]] = (fresh.open[i], fresh.high[i], fresh.low[i], fresh.close[i], fresh.volume[i])
    end
    all_dates = sort!(collect(keys(ex_map)))
    if length(all_dates) > max_bars
        all_dates = all_dates[(end - max_bars + 1):end]
    end
    n = length(all_dates)
    opn = Vector{Float64}(undef, n)
    hi = Vector{Float64}(undef, n)
    lo = Vector{Float64}(undef, n)
    cl = Vector{Float64}(undef, n)
    vol = Vector{Float64}(undef, n)
    for (i, d) in enumerate(all_dates)
        o, h, l, c, v = ex_map[d]
        opn[i] = o; hi[i] = h; lo[i] = l; cl[i] = c; vol[i] = v
    end
    return (series = OHLCVSeries(all_dates, opn, hi, lo, cl, vol), reset_needed = false)
end

function load_ohlcv_cache(path::AbstractString = DEFAULT_OHLCV_CACHE_PATH)::Dict{String, DailyOHLCV}
    raw = Dict{String, Tuple{Vector{Date}, Vector{Float64}, Vector{Float64}, Vector{Float64}, Vector{Float64}, Vector{Float64}}}()
    isfile(path) || return Dict{String, DailyOHLCV}()
    open(path, "r") do io
        eof(io) && return
        readline(io) # header
        for line in eachline(io)
            isempty(line) && continue
            parts = split(line, ',')
            length(parts) >= 7 || continue
            sym = String(parts[1])
            d = try
                Date(parts[2], dateformat"yyyy-mm-dd")
            catch
                continue
            end
            o = tryparse(Float64, parts[3])
            h = tryparse(Float64, parts[4])
            l = tryparse(Float64, parts[5])
            c = tryparse(Float64, parts[6])
            v = tryparse(Float64, parts[7])
            (isnothing(o) || isnothing(h) || isnothing(l) || isnothing(c) || isnothing(v)) && continue
            buf = get!(raw, sym) do
                (Date[], Float64[], Float64[], Float64[], Float64[], Float64[])
            end
            push!(buf[1], d); push!(buf[2], o); push!(buf[3], h); push!(buf[4], l); push!(buf[5], c); push!(buf[6], v)
        end
    end
    out = Dict{String, DailyOHLCV}()
    for (sym, buf) in raw
        out[sym] = filter_valid(OHLCVSeries(buf[1], buf[2], buf[3], buf[4], buf[5], buf[6]))
    end
    return out
end

function save_ohlcv_cache(
    path::AbstractString,
    cache::AbstractDict{String, <:OHLCVSeries};
    max_bars::Int = 320,
)::String
    mkpath(dirname(path))
    open(path, "w") do io
        println(io, "symbol,date,open,high,low,close,volume")
        for sym in sort!(collect(keys(cache)))
            s = cache[sym]
            n = length(s)
            n == 0 && continue
            start_i = max(1, n - max_bars + 1)
            for i in start_i:n
                @printf(io, "%s,%s,%.4f,%.4f,%.4f,%.4f,%.1f\n",
                    sym, s.dates[i], s.open[i], s.high[i], s.low[i], s.close[i], s.volume[i])
            end
        end
    end
    return path
end

"""
    fetch_daily_incremental(entries, cache; full_range = "15mo", inc_range = "1mo", max_concurrency = 10, today = Date(now_ist()), fetcher = fetch_daily)

Fetch daily bars using a rolling incremental cache with zero `Vector{Any}` boxing:
- Uses `Threads.@spawn` + `Base.acquire(sem) do ... end` into `Vector{Union{FetchOk, FetchErr}}`.
- Uses Julia 1.11+ `@atomic` fields on `FetchStats`.
- Parameterizes `fetcher::F` for full specialization.
- Warm symbols (>=220 bars & last bar within 14 days) fetch only `inc_range` (`1mo`); >15% overlap drift auto-resets.
"""
function fetch_daily_incremental(
    entries::AbstractVector{UniverseEntry},
    cache::AbstractDict{String, DailyOHLCV};
    full_range::AbstractString = "15mo",
    inc_range::AbstractString = "1mo",
    min_warm_bars::Int = 220,
    max_stale_days::Int = 14,
    max_concurrency::Int = 10,
    today::Date = Date(now_ist()),
    fetcher::F = (sym, rng) -> fetch_daily(sym, rng),
) where {F}
    sem = Base.Semaphore(max(1, max_concurrency))
    n = length(entries)
    fetched = Vector{FetchResult}(undef, n)
    stats = FetchStats()
    full_s = String(full_range)
    inc_s = String(inc_range)

    # Snapshot read-only lookup keys so spawned tasks never race with cache writes
    cache_snapshot = copy(cache)

    @sync for i in 1:n
        entry = entries[i]
        Threads.@spawn Base.acquire(sem) do
            fetched[i] = try
                cached = get(cache_snapshot, entry.symbol, nothing)
                is_warm = !isnothing(cached) &&
                          length(cached) >= min_warm_bars &&
                          !isempty(cached) &&
                          Dates.value(today - cached.dates[end]) <= max_stale_days
                rng = is_warm ? inc_s : full_s
                fresh = fetcher(entry.symbol, rng)
                if is_warm
                    @atomic stats.incremental_n += 1
                    merged, reset = merge_ohlcv(cached, fresh)
                    if reset
                        @atomic stats.split_resets += 1
                        merged = fetcher(entry.symbol, full_s)
                    end
                    FetchOk(entry, merged)
                else
                    @atomic stats.full_n += 1
                    FetchOk(entry, fresh)
                end
            catch err
                FetchErr(entry.symbol, first(sprint(showerror, err), 80))
            end
        end
    end

    ok_items = FetchOk[]
    failed = Tuple{String, String}[]
    sizehint!(ok_items, n)
    for r in fetched
        if r isa FetchOk
            cache[r.entry.symbol] = r.series
            push!(ok_items, r)
        else
            push!(failed, (r.symbol, r.reason))
        end
    end

    metrics = Vector{StockMetrics}(undef, length(ok_items))
    Base.Threads.@threads for i in eachindex(ok_items)
        item = ok_items[i]
        metrics[i] = compute_metrics(item.entry.symbol, item.entry.industry, item.series)
    end

    return (
        metrics = metrics,
        failed = failed,
        incremental_n = @atomic(stats.incremental_n),
        full_n = @atomic(stats.full_n),
        split_resets = @atomic(stats.split_resets),
    )
end
