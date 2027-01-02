#!/usr/bin/env julia
"""
10-Year (2016–2026) Multi-Cycle All-India OHLCV Builder (Pure Julia, Zero Extra Deps).

Reads `india_universe.csv` (active non-T2T/ASM/GSM/ESM NSE+BSE equities) plus benchmarks
`^NSEI`, `MONIFTY500.NS`, and `^INDIAVIX`, fetches split/dividend-adjusted daily OHLCV
from Yahoo Finance v8 Chart API (`2016-01-01` to latest), and writes gzipped CSV to
gitignored `research/out/eod_bars_10y.csv.gz`.

Note: Uses the current active universe snapshot retrospectively (survivorship bias —
delisted stocks are absent). Minimum 5y bars recommended for multi-cycle testing; newer
listings are retained and reported in the year-by-year coverage summary.

Usage:
  julia --project=research -t auto research/fetch_history_bars.jl [india_universe.csv] [out.csv.gz] [--min-turnover-cr 0.5] [--min-years 5.0]
"""

using Dates
using Downloads
using JSON
using Printf

const REPO_ROOT = normpath(joinpath(@__DIR__, ".."))
const T2T_SURV_SERIES = Set(["BE", "BZ", "Z", "T", "XT", "MT", "TS", "ST", "SM"])
const BENCHMARKS = ["^NSEI", "MONIFTY500.NS", "^INDIAVIX"]
const START_UNIX = Int64(floor(Dates.datetime2unix(DateTime(2016, 1, 1, 0, 0, 0))))
const IST_OFFSET = Second(19_800)

function _parse_flag(args::Vector{String}, flag::String, default::Float64)::Float64
    i = findfirst(==(flag), args)
    (i !== nothing && i < length(args)) ? something(tryparse(Float64, args[i + 1]), default) : default
end

function _split_csv(line::AbstractString)::Vector{String}
    out = String[]
    buf = IOBuffer()
    inq = false
    for ch in line
        if ch == '"'
            inq = !inq
        elseif ch == ',' && !inq
            push!(out, strip(String(take!(buf))))
        else
            write(buf, ch)
        end
    end
    push!(out, strip(String(take!(buf))))
    return out
end

function load_eligible_tickers(uni_path::String; min_turnover_cr::Float64 = 0.5)::Vector{String}
    isfile(uni_path) || error("Universe file not found: $(uni_path)")
    lines = readlines(uni_path)
    length(lines) > 1 || return copy(BENCHMARKS)
    hdr = uppercase.(_split_csv(lines[1]))
    ti = something(findfirst(==("YAHOO_TICKER"), hdr), 2)
    sri = findfirst(==("SERIES"), hdr)
    ai = findfirst(==("ACTIVE_FLAG"), hdr)
    toi = findfirst(==("LAST_TURNOVER_CR"), hdr)
    survi = findfirst(x -> x in ("ASM", "GSM", "ESM", "SURVEILLANCE"), hdr)

    tickers = String[]
    seen = Set{String}()
    for l in @view lines[2:end]
        isempty(strip(l)) && continue
        p = _split_csv(l)
        length(p) >= ti || continue
        if ai !== nothing && length(p) >= ai
            lowercase(p[ai]) in ("true", "1", "yes") || continue
        end
        if sri !== nothing && length(p) >= sri
            uppercase(p[sri]) in T2T_SURV_SERIES && continue
        end
        if survi !== nothing && length(p) >= survi
            sv = lowercase(p[survi])
            (!isempty(sv) && sv != "false" && sv != "none" && sv != "0") && continue
        end
        if toi !== nothing && length(p) >= toi && min_turnover_cr > 0.0
            tv = tryparse(Float64, p[toi])
            (tv === nothing || tv < min_turnover_cr) && continue
        end
        yt = String(p[ti])
        if !isempty(yt) && !(yt in seen)
            push!(seen, yt)
            push!(tickers, yt)
        end
    end
    for bm in BENCHMARKS
        if !(bm in seen)
            pushfirst!(tickers, bm)
            push!(seen, bm)
        end
    end
    return tickers
end

function fetch_yahoo_10y(ticker::String; end_unix::Int64, is_bench::Bool = false)
    enc = replace(ticker, "^" => "%5E", "&" => "%26")
    url = "https://query1.finance.yahoo.com/v8/finance/chart/$(enc)?period1=$(START_UNIX)&period2=$(end_unix)&interval=1d&events=div%2Csplits"
    headers = ["User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-Research/5.3)"]
    for attempt in 1:3
        io = IOBuffer()
        try
            Downloads.download(url, io; headers = headers, timeout = 20.0)
            raw = String(take!(io))
            data = JSON.parse(raw)
            chart = get(data, "chart", nothing)
            res = chart === nothing ? nothing : get(chart, "result", nothing)
            (res === nothing || isempty(res)) && return (ok = false, sym = ticker, rows = Tuple{Date, Float64, Float64, Float64, Float64, Float64}[], err = "empty")
            item = res[1]
            ts_vec = get(item, "timestamp", nothing)
            ind = get(item, "indicators", nothing)
            q_vec = ind === nothing ? nothing : get(ind, "quote", nothing)
            (ts_vec === nothing || q_vec === nothing || isempty(q_vec)) && return (ok = false, sym = ticker, rows = Tuple{Date, Float64, Float64, Float64, Float64, Float64}[], err = "missing_quote")
            q = q_vec[1]
            opens = get(q, "open", Any[])
            highs = get(q, "high", Any[])
            lows = get(q, "low", Any[])
            closes = get(q, "close", Any[])
            vols = get(q, "volume", Any[])
            adj_vec = ind === nothing ? nothing : get(ind, "adjclose", nothing)
            adjs = (adj_vec !== nothing && !isempty(adj_vec)) ? get(adj_vec[1], "adjclose", nothing) : nothing

            n = length(ts_vec)
            rows = Tuple{Date, Float64, Float64, Float64, Float64, Float64}[]
            sizehint!(rows, n)
            last_d = Date(1900, 1, 1)
            for i in 1:n
                (i <= length(opens) && i <= length(highs) && i <= length(lows) && i <= length(closes)) || continue
                (opens[i] === nothing || highs[i] === nothing || lows[i] === nothing || closes[i] === nothing) && continue
                o = Float64(opens[i]); h = Float64(highs[i]); l = Float64(lows[i]); c = Float64(closes[i])
                (isfinite(o) && isfinite(h) && isfinite(l) && isfinite(c) && o > 0.0 && h > 0.0 && l > 0.0 && c > 0.0) || continue
                factor = 1.0
                if adjs !== nothing && i <= length(adjs) && adjs[i] !== nothing
                    ac = Float64(adjs[i])
                    if isfinite(ac) && ac > 0.0
                        factor = ac / c
                    end
                end
                v = (i <= length(vols) && vols[i] !== nothing) ? max(0.0, Float64(vols[i])) : 0.0
                d = Date(Dates.unix2datetime(Int64(ts_vec[i])) + IST_OFFSET)
                if d == last_d && !isempty(rows)
                    rows[end] = (d, o * factor, h * factor, l * factor, c * factor, v)
                elseif d > last_d
                    push!(rows, (d, o * factor, h * factor, l * factor, c * factor, v))
                    last_d = d
                end
            end
            return (ok = !isempty(rows), sym = ticker, rows = rows, err = isempty(rows) ? "no_bars" : "")
        catch e
            if attempt == 3
                return (ok = false, sym = ticker, rows = Tuple{Date, Float64, Float64, Float64, Float64, Float64}[], err = sprint(showerror, e))
            end
            sleep(0.5 * attempt)
        end
    end
end

function main(args::Vector{String})
    pos = String[]
    i = 1
    while i <= length(args)
        if args[i] in ("--min-turnover-cr", "--min-years", "--concurrency")
            i += 2
        else
            push!(pos, args[i])
            i += 1
        end
    end
    uni_path = length(pos) >= 1 ? pos[1] : (
        isfile(joinpath(REPO_ROOT, "_data", "india_universe.csv")) ?
        joinpath(REPO_ROOT, "_data", "india_universe.csv") :
        joinpath(REPO_ROOT, "config", "india_universe.csv")
    )
    out_path = length(pos) >= 2 ? pos[2] : joinpath(REPO_ROOT, "research", "out", "eod_bars_10y.csv.gz")
    min_to = _parse_flag(args, "--min-turnover-cr", 0.5)
    min_yrs = _parse_flag(args, "--min-years", 0.0) # keep all active; report >=5y and >=10y counts
    conc = max(1, Int(round(_parse_flag(args, "--concurrency", 16.0))))

    tickers = load_eligible_tickers(uni_path; min_turnover_cr = min_to)
    end_unix = Int64(floor(Dates.datetime2unix(now(UTC)))) + 86_400
    bm_set = Set(BENCHMARKS)
    println("Fetching 10Y adjusted OHLCV (2016-01-01..latest) for $(length(tickers)) tickers (min_turnover_cr=$(min_to), conc=$(conc))...")
    t0 = time()

    sem = Base.Semaphore(conc)
    tasks = map(tickers) do tk
        Threads.@spawn Base.acquire(sem) do
            fetch_yahoo_10y(tk; end_unix = end_unix, is_bench = (tk in bm_set))
        end
    end
    results = fetch.(tasks)

    mkpath(dirname(abspath(out_path)))
    tmp_csv = out_path * ".tmp.csv"
    yr_syms = Dict{Int, Set{String}}(y => Set{String}() for y in 2016:2026)
    ok_cnt = 0
    ge5y = 0
    ge9y = 0
    tot_rows = 0
    fail_cnt = 0

    open(tmp_csv, "w") do io
        println(io, "Symbol,Date,Open,High,Low,Close,Volume")
        for r in results
            if !r.ok
                fail_cnt += 1
                continue
            end
            span_yrs = Dates.value(r.rows[end][1] - r.rows[1][1]) / 365.25
            if !(r.sym in bm_set) && min_yrs > 0.0 && span_yrs < min_yrs
                continue
            end
            ok_cnt += 1
            span_yrs >= 5.0 && (ge5y += 1)
            span_yrs >= 9.0 && (ge9y += 1)
            for (d, o, h, l, c, v) in r.rows
                y = year(d)
                haskey(yr_syms, y) && push!(yr_syms[y], r.sym)
                @printf(io, "%s,%s,%.4f,%.4f,%.4f,%.4f,%.0f\n", r.sym, d, o, h, l, c, v)
                tot_rows += 1
            end
        end
    end
    run(pipeline(`gzip -c $(tmp_csv)`, stdout = out_path))
    rm(tmp_csv; force = true)
    elapsed = round(time() - t0; digits = 1)
    sz_mb = round(filesize(out_path) / (1024 * 1024); digits = 1)

    println("Saved $(out_path) ($(sz_mb) MB) in $(elapsed)s | ok=$(ok_cnt) fail=$(fail_cnt) rows=$(tot_rows) | >=5y=$(ge5y) >=9y=$(ge9y)")
    println("Symbol coverage by year (2016..2026):")
    for y in 2016:2026
        @printf("  %d: %d symbols\n", y, length(yr_syms[y]))
    end
    println("Benchmarks present: " * join([b for b in BENCHMARKS if any(r -> r.ok && r.sym == b, results)], ", "))
    println("SURVIVORSHIP BIAS DISCLAIMER: Uses current active NSE+BSE universe snapshot retrospectively; delisted/merged stocks are absent.")
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
