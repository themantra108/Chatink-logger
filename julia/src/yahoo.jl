"""Yahoo chart API via HTTP.jl. Live quotes stay labelled delayed."""

using HTTP

const YAHOO_CHART = "https://query1.finance.yahoo.com/v8/finance/chart/"
const YAHOO_HEADERS = ["User-Agent" => "Mozilla/5.0"]

function yahoo_symbol(symbol::String)::String
    s = symbol
    (startswith(s, "^") || endswith(s, ".NS") || endswith(s, ".BO")) && return s
    return s * ".NS"
end

function _chart(symbol::AbstractString, interval::AbstractString, range_::AbstractString)
    encoded = HTTP.escapeuri(yahoo_symbol(symbol))
    last_err = "unknown"
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com")
        url = "https://$host/v8/finance/chart/$encoded?interval=$(interval)&range=$(range_)"
        try
            resp = HTTP.get(
                url, YAHOO_HEADERS; readtimeout=20, retry=false, status_exception=false
            )
            if resp.status == 200
                payload = JSON3.read(String(resp.body))
                chart = _object_or_nothing(payload, :chart)
                chart === nothing && (last_err="empty_result"; continue)
                result = chart.result
                if result isa JSON3.Array && !isempty(result)
                    return result[1]
                end
                last_err = "empty_result"
            else
                last_err = "HTTP $(resp.status)"
            end
        catch err
            last_err = sprint(showerror, err)
        end
    end
    return throw(FetchError(String(symbol), last_err))
end

function _object_or_nothing(payload, key::Symbol)
    payload isa JSON3.Object || return nothing
    hasproperty(payload, key) || return nothing
    val = getproperty(payload, key)
    return val isa JSON3.Object ? val : nothing
end

function chart_to_daily(
    result, symbol::AbstractString, industry::AbstractString=""
)::DailySeries
    ts = hasproperty(result, :timestamp) ? result.timestamp : nothing
    ts isa JSON3.Array || throw(FetchError(String(symbol), "missing timestamps"))
    indicators = result.indicators
    q = indicators.quote[1]
    bars = Bar[]
    n = length(ts)
    for i in 1:n
        close = _quote_num(q.close, i)
        high = _quote_num(q.high, i)
        low = _quote_num(q.low, i)
        (close === nothing || high === nothing || low === nothing) && continue
        stamp = Int(ts[i])
        dt = astimezone(ZonedDateTime(unix2datetime(stamp), TimeZone("UTC")), IST)
        open = something(_quote_num(q.open, i), close)
        vol = something(_quote_num(q.volume, i), 0.0)
        push!(bars, Bar(Date(dt), open, high, low, close, vol))
    end
    isempty(bars) && throw(FetchError(String(symbol), "empty_result"))
    # Keep last print per date, matching pandas drop_duplicates keep=last.
    by_day = Dict{Date,Bar}()
    order = Date[]
    for bar in bars
        if !haskey(by_day, bar.date)
            push!(order, bar.date)
        end
        by_day[bar.date] = bar
    end
    sort!(order)
    return DailySeries(symbol, industry, Bar[by_day[d] for d in order])
end

function _quote_num(arr, i::Int)::MaybeF64
    arr isa JSON3.Array || return nothing
    i > length(arr) && return nothing
    v = arr[i]
    v === nothing && return nothing
    v isa Number && return Float64(v)
    return nothing
end

function fetch_daily(
    symbol::AbstractString,
    range_::AbstractString="15mo";
    min_bars::Int=25,
    industry::AbstractString="",
)::DailySeries
    series = chart_to_daily(_chart(symbol, "1d", range_), symbol, industry)
    length(series) < min_bars &&
        throw(FetchError(String(symbol), "short_history($(length(series)))"))
    return series
end
