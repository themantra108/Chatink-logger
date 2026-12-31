"""
Yahoo Finance v8 chart API client using HTTP.jl + JSON.jl.
Mirrors the query1/query2 host fallback and NSE `.NS` normalization.
Live quotes remain delayed; always confirm on Zerodha Kite before placing orders.
"""

const YAHOO_HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")
const YAHOO_HEADERS = ["User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-Julia/4.1)"]

function normalize_yahoo_symbol(symbol::AbstractString)::String
    s = uppercase(strip(symbol))
    (startswith(s, "^") || endswith(s, ".NS") || endswith(s, ".BO")) && return s
    return s * ".NS"
end

function fetch_yahoo_chart(symbol::AbstractString, interval::AbstractString, range_str::AbstractString; timeout::Int = 20)
    ysym = normalize_yahoo_symbol(symbol)
    last_err = nothing
    for host in YAHOO_HOSTS
        url = "https://$(host)/v8/finance/chart/$(HTTP.escapeuri(ysym))?interval=$(interval)&range=$(range_str)"
        try
            resp = HTTP.get(url, YAHOO_HEADERS; request_timeout = timeout, connect_timeout = timeout, status_exception = true)
            payload = JSON.parse(String(resp.body))
            chart = get(payload, "chart", nothing)
            isnothing(chart) && throw(YahooFetchError(ysym, "empty chart payload"))
            results = get(chart, "result", nothing)
            (isnothing(results) || isempty(results)) && throw(YahooFetchError(ysym, "no chart result"))
            return results[1]
        catch err
            last_err = err
        end
    end
    throw(isnothing(last_err) ? YahooFetchError(ysym, "fetch failed on all hosts") : last_err)
end

_to_f64(x)::Float64 = (isnothing(x) || ismissing(x)) ? NaN : Float64(x)

function chart_to_daily(result)::DailyOHLCV
    ts_raw = get(result, "timestamp", nothing)
    (isnothing(ts_raw) || isempty(ts_raw)) && return OHLCVSeries(Date[], Float64[], Float64[], Float64[], Float64[], Float64[])
    q = result["indicators"]["quote"][1]
    n = length(ts_raw)
    dates = Vector{Date}(undef, n)
    opn = Vector{Float64}(undef, n)
    hi = Vector{Float64}(undef, n)
    lo = Vector{Float64}(undef, n)
    cl = Vector{Float64}(undef, n)
    vol = Vector{Float64}(undef, n)
    for i in 1:n
        dates[i] = Date(unix_to_ist(ts_raw[i]))
        opn[i] = _to_f64(q["open"][i])
        hi[i] = _to_f64(q["high"][i])
        lo[i] = _to_f64(q["low"][i])
        cl[i] = _to_f64(q["close"][i])
        v = _to_f64(q["volume"][i])
        vol[i] = isfinite(v) ? v : 0.0
    end
    return filter_valid(OHLCVSeries(dates, opn, hi, lo, cl, vol))
end

function chart_to_intraday(result)::IntradaySeries
    ts_raw = get(result, "timestamp", nothing)
    (isnothing(ts_raw) || isempty(ts_raw)) && return IntradaySeries(DateTime[], Float64[], Float64[], Float64[], Float64[], Float64[])
    q = result["indicators"]["quote"][1]
    ts = DateTime[]
    opn = Float64[]
    hi = Float64[]
    lo = Float64[]
    cl = Float64[]
    vol = Float64[]
    for i in eachindex(ts_raw)
        c = _to_f64(q["close"][i])
        h = _to_f64(q["high"][i])
        l = _to_f64(q["low"][i])
        (isfinite(c) && isfinite(h) && isfinite(l)) || continue
        o = _to_f64(q["open"][i])
        v = _to_f64(q["volume"][i])
        push!(ts, unix_to_ist(ts_raw[i]))
        push!(opn, isfinite(o) ? o : c)
        push!(hi, h)
        push!(lo, l)
        push!(cl, c)
        push!(vol, isfinite(v) ? v : 0.0)
    end
    return IntradaySeries(ts, opn, hi, lo, cl, vol)
end

fetch_daily(symbol::AbstractString, range_str::AbstractString = "15mo")::DailyOHLCV =
    chart_to_daily(fetch_yahoo_chart(symbol, "1d", range_str))

fetch_intraday(symbol::AbstractString; interval::AbstractString = "5m", range_str::AbstractString = "1d")::IntradaySeries =
    chart_to_intraday(fetch_yahoo_chart(symbol, interval, range_str))

fetch_m30(symbol::AbstractString)::IntradaySeries =
    chart_to_intraday(fetch_yahoo_chart(symbol, "30m", "5d"))

# Concrete 2-type Union for Union-splitting (zero Vector{Any} boxing)
struct FetchOk
    entry::UniverseEntry
    series::DailyOHLCV
end

struct FetchErr
    symbol::String
    reason::String
end

const FetchResult = Union{FetchOk, FetchErr}

mutable struct FetchStats
    @atomic incremental_n::Int
    @atomic full_n::Int
    @atomic split_resets::Int
end

FetchStats() = FetchStats(0, 0, 0)

"""
    fetch_daily_batch(entries; range_str = "15mo", max_concurrency = 10, fetcher = fetch_daily) -> (metrics, failed)

Fetch daily bars concurrently using `Threads.@spawn` + `Base.acquire(sem) do ... end`
into a concrete `Vector{Union{FetchOk, FetchErr}}` (zero `Vector{Any}` boxing), then
compute metrics in parallel with `Base.Threads.@threads`.
"""
function fetch_daily_batch(
    entries::AbstractVector{UniverseEntry};
    range_str::AbstractString = "15mo",
    max_concurrency::Int = 10,
    fetcher::F = (sym, rng) -> fetch_daily(sym, rng),
) where {F}
    sem = Base.Semaphore(max(1, max_concurrency))
    n = length(entries)
    results = Vector{FetchResult}(undef, n)
    rng_s = String(range_str)
    @sync for i in 1:n
        entry = entries[i]
        Threads.@spawn Base.acquire(sem) do
            results[i] = try
                FetchOk(entry, fetcher(entry.symbol, rng_s))
            catch err
                FetchErr(entry.symbol, first(sprint(showerror, err), 80))
            end
        end
    end
    ok_items = FetchOk[]
    failed = Tuple{String, String}[]
    sizehint!(ok_items, n)
    for r in results
        if r isa FetchOk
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
    return (metrics = metrics, failed = failed)
end

