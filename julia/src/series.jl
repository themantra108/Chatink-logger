"""Daily series IO. Tables.jl rows in memory; Arrow.jl for typed caches; CSV for fixtures."""

using Tables
using Arrow

Tables.istable(::Type{DailySeries}) = true
Tables.rowaccess(::Type{DailySeries}) = true
Tables.rows(s::DailySeries) = s
function Base.iterate(s::DailySeries, i=1)
    return if i > length(s)
        nothing
    else
        (
            (
                Date=s.dates[i],
                Open=s.open[i],
                High=s.high[i],
                Low=s.low[i],
                Close=s.close[i],
                Volume=s.volume[i],
            ),
            i + 1,
        )
    end
end

function fixture_stem(symbol::AbstractString)::String
    return replace(replace(String(symbol), "^" => "IDX_"), "." => "_")
end

function load_series_csv(
    path::AbstractString, symbol::AbstractString, industry::AbstractString=""
)::DailySeries
    isfile(path) || throw(DataError("Missing series CSV: $path"))
    lines = readlines(path)
    isempty(lines) && throw(DataError("$symbol: empty history"))
    header = lowercase.(_split_csv_line(lines[1]))
    idx = Dict(name => i for (i, name) in enumerate(header))
    bars = Bar[]
    seen = Dict{Date,Int}()
    for line in lines[2:end]
        isempty(strip(line)) && continue
        cols = _split_csv_line(line)
        close = _maybe_f64(_col(cols, idx, "close"))
        high = _maybe_f64(_col(cols, idx, "high"))
        low = _maybe_f64(_col(cols, idx, "low"))
        (close === nothing || high === nothing || low === nothing) && continue
        day = Date(_col(cols, idx, "date")[1:10])
        open = something(_maybe_f64(_col(cols, idx, "open")), close)
        vol = something(_maybe_f64(_col(cols, idx, "volume")), 0.0)
        bar = Bar(day, open, high, low, close, vol)
        if haskey(seen, day)
            bars[seen[day]] = bar
        else
            push!(bars, bar)
            seen[day] = length(bars)
        end
    end
    sort!(bars; by=b -> b.date)
    isempty(bars) && throw(DataError("$symbol: empty history"))
    return DailySeries(symbol, industry, bars)
end

function _col(cols::Vector{String}, idx::Dict{String,Int}, name::String)::String
    i = get(idx, name, 0)
    (i == 0 || i > length(cols)) && return ""
    return cols[i]
end

function _maybe_f64(x)::MaybeF64
    x === nothing && return nothing
    x isa Missing && return nothing
    x isa Number && return isfinite(Float64(x)) ? Float64(x) : nothing
    text = strip(String(x))
    isempty(text) && return nothing
    try
        v = parse(Float64, text)
        return isfinite(v) ? v : nothing
    catch
        return nothing
    end
end

function write_series_arrow(path::AbstractString, series::DailySeries)
    mkpath(dirname(path))
    Arrow.write(path, Tables.columntable(series))
    return path
end

function load_series_arrow(
    path::AbstractString, symbol::AbstractString, industry::AbstractString=""
)::DailySeries
    tbl = Arrow.Table(path)
    n = length(tbl.Close)
    bars = Vector{Bar}(undef, n)
    @inbounds for i in 1:n
        bars[i] = Bar(
            Date(tbl.Date[i]),
            Float64(tbl.Open[i]),
            Float64(tbl.High[i]),
            Float64(tbl.Low[i]),
            Float64(tbl.Close[i]),
            Float64(tbl.Volume[i]),
        )
    end
    return DailySeries(symbol, industry, bars)
end

function drop_session(series::DailySeries, day::Date)::DailySeries
    keep = series.dates .< day
    any(keep) || throw(DataError("$(series.symbol): no bar before $day"))
    bars = Bar[
        Bar(
            series.dates[i],
            series.open[i],
            series.high[i],
            series.low[i],
            series.close[i],
            series.volume[i],
        ) for i in eachindex(series.dates) if keep[i]
    ]
    return DailySeries(series.symbol, series.industry, bars)
end
