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
            chart === nothing && error("empty chart payload")
            results = get(chart, "result", nothing)
            (results === nothing || isempty(results)) && error("no chart result for $(ysym)")
            return results[1]
        catch err
            last_err = err
        end
    end
    throw(last_err === nothing ? ErrorException("Yahoo fetch failed for $(ysym)") : last_err)
end

_to_f64(x)::Float64 = (x === nothing || x isa Missing) ? NaN : Float64(x)

function chart_to_daily(result)::OHLCVSeries
    ts_raw = get(result, "timestamp", nothing)
    (ts_raw === nothing || isempty(ts_raw)) && return OHLCVSeries(Date[], Float64[], Float64[], Float64[], Float64[], Float64[])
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
    (ts_raw === nothing || isempty(ts_raw)) && return IntradaySeries(DateTime[], Float64[], Float64[], Float64[], Float64[], Float64[])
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

fetch_daily(symbol::AbstractString, range_str::AbstractString = "15mo")::OHLCVSeries =
    chart_to_daily(fetch_yahoo_chart(symbol, "1d", range_str))

fetch_intraday(symbol::AbstractString; interval::AbstractString = "5m", range_str::AbstractString = "1d")::IntradaySeries =
    chart_to_intraday(fetch_yahoo_chart(symbol, interval, range_str))

fetch_m30(symbol::AbstractString)::IntradaySeries =
    chart_to_intraday(fetch_yahoo_chart(symbol, "30m", "5d"))

"""
    fetch_daily_batch(entries; range_str = "15mo", max_concurrency = 8, fetcher = fetch_daily) -> (metrics, failed)

Fetch daily bars concurrently across `entries::Vector{UniverseEntry}` using bounded
async tasks (`Base.Semaphore`), cutting 500-symbol evening runtime substantially while
staying polite to Yahoo Finance rate limits.
"""
function fetch_daily_batch(
    entries::AbstractVector{UniverseEntry};
    range_str::AbstractString = "15mo",
    max_concurrency::Int = 10,
    fetcher::Function = (sym, rng) -> fetch_daily(sym, rng),
)
    sem = Base.Semaphore(max(1, max_concurrency))
    results = Vector{Any}(undef, length(entries))
    @sync for (i, entry) in enumerate(entries)
        @async begin
            Base.acquire(sem)
            try
                series = fetcher(entry.symbol, range_str)
                results[i] = (:ok, entry, series)
            catch err
                results[i] = (:err, (entry.symbol, first(sprint(showerror, err), 80)))
            finally
                Base.release(sem)
            end
        end
    end
    ok_items = Tuple{UniverseEntry, OHLCVSeries}[]
    failed = Tuple{String, String}[]
    for r in results
        if r[1] === :ok
            push!(ok_items, (r[2], r[3]))
        else
            push!(failed, r[2])
        end
    end
    metrics = Vector{StockMetrics}(undef, length(ok_items))
    Base.Threads.@threads for i in eachindex(ok_items)
        entry, series = ok_items[i]
        metrics[i] = compute_metrics(entry.symbol, entry.industry, series)
    end
    return (metrics = metrics, failed = failed)
end

