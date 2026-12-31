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

function load_ohlcv_cache(path::AbstractString = DEFAULT_OHLCV_CACHE_PATH)::Dict{String, OHLCVSeries}
    raw = Dict{String, Tuple{Vector{Date}, Vector{Float64}, Vector{Float64}, Vector{Float64}, Vector{Float64}, Vector{Float64}}}()
    isfile(path) || return Dict{String, OHLCVSeries}()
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
            (o === nothing || h === nothing || l === nothing || c === nothing || v === nothing) && continue
            buf = get!(raw, sym) do
                (Date[], Float64[], Float64[], Float64[], Float64[], Float64[])
            end
            push!(buf[1], d); push!(buf[2], o); push!(buf[3], h); push!(buf[4], l); push!(buf[5], c); push!(buf[6], v)
        end
    end
    out = Dict{String, OHLCVSeries}()
    for (sym, buf) in raw
        out[sym] = filter_valid(OHLCVSeries(buf[1], buf[2], buf[3], buf[4], buf[5], buf[6]))
    end
    return out
end

function save_ohlcv_cache(
    path::AbstractString,
    cache::AbstractDict{String, OHLCVSeries};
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

Fetch daily bars using a rolling incremental cache:
- Warm symbols (>=220 bars & last bar within 14 days) fetch only `inc_range` (`1mo`).
- Cold or stale symbols fetch `full_range` (`15mo`).
- Overlapping >15% close drift (splits/bonuses) automatically triggers a clean `full_range` refetch.
- Separates async I/O fetching from CPU-parallel `Base.Threads.@threads` metric computation.
"""
function fetch_daily_incremental(
    entries::AbstractVector{UniverseEntry},
    cache::AbstractDict{String, OHLCVSeries};
    full_range::AbstractString = "15mo",
    inc_range::AbstractString = "1mo",
    min_warm_bars::Int = 220,
    max_stale_days::Int = 14,
    max_concurrency::Int = 10,
    today::Date = Date(now_ist()),
    fetcher::Function = (sym, rng) -> fetch_daily(sym, rng),
)
    sem = Base.Semaphore(max(1, max_concurrency))
    n = length(entries)
    fetched = Vector{Any}(undef, n)
    inc_hits = Threads.Atomic{Int}(0)
    full_hits = Threads.Atomic{Int}(0)
    split_resets = Threads.Atomic{Int}(0)

    @sync for (i, entry) in enumerate(entries)
        @async begin
            Base.acquire(sem)
            try
                cached = get(cache, entry.symbol, nothing)
                is_warm = cached !== nothing &&
                          length(cached) >= min_warm_bars &&
                          !isempty(cached) &&
                          Dates.value(today - cached.dates[end]) <= max_stale_days
                rng = is_warm ? inc_range : full_range
                fresh = fetcher(entry.symbol, rng)
                if is_warm
                    Threads.atomic_add!(inc_hits, 1)
                    merged, reset = merge_ohlcv(cached, fresh)
                    if reset
                        Threads.atomic_add!(split_resets, 1)
                        merged = fetcher(entry.symbol, full_range)
                    end
                    fetched[i] = (:ok, entry, merged)
                else
                    Threads.atomic_add!(full_hits, 1)
                    fetched[i] = (:ok, entry, fresh)
                end
            catch err
                fetched[i] = (:err, (entry.symbol, first(sprint(showerror, err), 80)))
            finally
                Base.release(sem)
            end
        end
    end

    # CPU-parallel metric computation on all available threads
    ok_items = Tuple{UniverseEntry, OHLCVSeries}[]
    failed = Tuple{String, String}[]
    for r in fetched
        if r[1] === :ok
            entry, series = r[2], r[3]
            cache[entry.symbol] = series
            push!(ok_items, (entry, series))
        else
            push!(failed, r[2])
        end
    end

    metrics = Vector{StockMetrics}(undef, length(ok_items))
    Base.Threads.@threads for i in eachindex(ok_items)
        entry, series = ok_items[i]
        metrics[i] = compute_metrics(entry.symbol, entry.industry, series)
    end

    return (
        metrics = metrics,
        failed = failed,
        incremental_n = inc_hits[],
        full_n = full_hits[],
        split_resets = split_resets[],
    )
end
