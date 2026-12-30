"""Public CSV outputs. Market data and scan results only."""

const DATA_DIR = joinpath(REPO_ROOT, "data")

const SCAN_CANDIDATE_HEADERS = [
    "Rank",
    "Symbol",
    "Industry",
    "Close",
    "ADR20%",
    "ATR14",
    "Ext 50MA (ATR)",
    "Avg ₹ Cr",
    "RVOL20",
    "RS 1M vs Nifty",
    "3M Return",
    "Off 52W High",
    "Ticket",
    "Source",
    "RS_STS%",
    "RS Thrust Rate %",
    "R84 Tight (5EMA)",
    "R90 Daily Tight",
    "R95 Harami+ADR",
    "R85 Reversal",
    "Data As-Of",
    "Run IST",
]
const MARKET_DIARY_HEADERS = [
    "Date",
    "Nifty Close",
    "Regime",
    "Pct Above 20DMA",
    "New Highs",
    "New Lows",
    "EW Ratio",
    "Source",
    "Notes",
    "Nifty Up-Day Streak",
    "Run IST",
]
const COMPUTE_STATUS_HEADERS = ["job", "last run IST", "status", "message"]
const EOD_CACHE_HEADERS = [
    "Symbol",
    "Industry",
    "Last Bar Date",
    "Close",
    "50-DMA",
    "200-DMA",
    "ATR14",
    "20D ADR%",
    "Avg Volume 20D",
    "Avg ₹ Volume 20D",
    "Status",
    "Data As-Of",
    "Updated IST",
]
const EOD_BAR_HEADERS = ["Symbol", "Date", "Open", "High", "Low", "Close", "Volume"]

function _cell(v)::String
    v === nothing && return ""
    return string(v)
end

function write_csv(
    path::AbstractString, headers::Vector{String}, rows::Vector{<:AbstractVector}
)
    mkpath(dirname(path))
    open(path, "w") do io
        println(io, join((_csv_escape(h) for h in headers), ","))
        for row in rows
            padded = Any[i <= length(row) ? row[i] : "" for i in 1:length(headers)]
            println(io, join((_csv_escape(_cell(v)) for v in padded), ","))
        end
    end
end

function _csv_escape(s::String)::String
    if occursin(',', s) || occursin('"', s) || occursin('\n', s)
        return "\"" * replace(s, "\"" => "\"\"") * "\""
    end
    return s
end

function scan_candidate_rows(payload::EveningPayload)::Vector{Vector{Any}}
    analysis = payload.analysis
    rows = Vector{Any}[]
    for i in 1:length(analysis.cand_mat)
        cand = analysis.cand_mat[i]
        (length(cand) < 2 || isempty(strip(string(cand[2])))) && continue
        rs = i + 1 <= length(analysis.rs_mat) ? analysis.rs_mat[i + 1] : Any["", ""]
        screen = if i + 1 <= length(analysis.screen_mat)
            analysis.screen_mat[i + 1]
        else
            Any["", "", "", ""]
        end
        push!(
            rows,
            vcat(
                cand[1:14],
                rs[1:2],
                screen[1:4],
                Any[string(analysis.as_of), payload.run_ist],
            ),
        )
    end
    return rows
end

function write_evening_csvs(
    cfg::TrackerConfig, payload::EveningPayload; data_dir::AbstractString=DATA_DIR
)
    written = String[]
    status = payload.status
    run_ist = payload.run_ist
    if status == "OK"
        if output_enabled(cfg, :scan_candidates, :csv)
            path = joinpath(data_dir, "scan_candidates.csv")
            write_csv(path, SCAN_CANDIDATE_HEADERS, scan_candidate_rows(payload))
            push!(written, path)
        end
        if output_enabled(cfg, :market_diary, :csv)
            path = joinpath(data_dir, "market_diary.csv")
            _upsert_diary(path, payload)
            push!(written, path)
        end
        if output_enabled(cfg, :eod_cache, :csv)
            path = joinpath(data_dir, "eod_cache.csv")
            write_csv(path, EOD_CACHE_HEADERS, eod_cache_rows(payload))
            push!(written, path)
            bars_path = joinpath(data_dir, "eod_bars.csv")
            write_eod_bars(payload.histories, bars_path)
            push!(written, bars_path)
        end
        analysis = payload.analysis
        message = "Coverage $(analysis.valid_n)/$(analysis.uni_n) | candidates $(length(analysis.candidates))"
    else
        message = status
    end
    if output_enabled(cfg, :compute_status, :csv)
        path = joinpath(data_dir, "compute_status.csv")
        upsert_compute_status(path, "evening", run_ist, status, message)
        push!(written, path)
    end
    return written
end

function eod_cache_rows(payload::EveningPayload)
    analysis = payload.analysis
    rows = Vector{Any}[]
    for item in payload.cache
        adr = item.adr20_pct
        push!(
            rows,
            Any[
                item.symbol,
                item.industry,
                item.date === nothing ? "" : string(item.date),
                item.close === nothing ? "" : item.close,
                item.sma50 === nothing ? "" : item.sma50,
                item.sma200 === nothing ? "" : item.sma200,
                item.atr14 === nothing ? "" : item.atr14,
                adr === nothing ? "" : adr / 100.0,
                item.avg_vol20 === nothing ? "" : item.avg_vol20,
                item.avg_rupee_vol20 === nothing ? "" : item.avg_rupee_vol20,
                item.status,
                string(analysis.as_of),
                payload.run_ist,
            ],
        )
    end
    return rows
end

function write_eod_bars(histories::Dict{String,DailySeries}, path::AbstractString)
    rows = Vector{Any}[]
    for symbol in sort(collect(keys(histories)))
        series = histories[symbol]
        for i in 1:length(series)
            push!(
                rows,
                Any[
                    symbol,
                    string(series.dates[i]),
                    series.open[i],
                    series.high[i],
                    series.low[i],
                    series.close[i],
                    series.volume[i],
                ],
            )
        end
    end
    write_csv(path, EOD_BAR_HEADERS, rows)
    return path
end

function _upsert_diary(path::AbstractString, payload::EveningPayload)
    analysis = payload.analysis
    new_row = Any[
        string(analysis.as_of),
        analysis.nifty_close === nothing ? "" : analysis.nifty_close,
        analysis.regime,
        analysis.pct20,
        analysis.nh,
        analysis.nl,
        analysis.ew_ratio === nothing ? "" : analysis.ew_ratio,
        payload.source,
        analysis.notes,
        analysis.nifty_streak === nothing ? "" : analysis.nifty_streak,
        payload.run_ist,
    ]
    existing = Vector{Vector{String}}()
    if isfile(path)
        lines = readlines(path)
        for line in lines[2:end]
            push!(existing, _split_csv_line(line))
        end
    end
    date_key = string(analysis.as_of)
    kept = Vector{Any}[]
    replaced = false
    for row in existing
        key = isempty(row) ? "" : row[1][1:min(10, lastindex(row[1]))]
        if key == date_key
            push!(kept, new_row)
            replaced = true
        else
            push!(kept, Any[row...])
        end
    end
    replaced || push!(kept, new_row)
    sort!(kept; by=r -> string(r[1]))
    return write_csv(path, MARKET_DIARY_HEADERS, kept)
end

function upsert_compute_status(
    path::AbstractString, job::String, run_ist::String, status::String, message::String
)
    rows = Vector{Vector{String}}()
    if isfile(path)
        lines = readlines(path)
        for line in lines[2:end]
            isempty(strip(line)) && continue
            push!(rows, _split_csv_line(line))
        end
    end
    message = message[1:min(300, lastindex(message))]
    found = false
    out = Vector{Any}[]
    for row in rows
        if !isempty(row) && row[1] == job
            push!(out, Any[job, run_ist, status, message])
            found = true
        else
            push!(out, Any[row...])
        end
    end
    found || push!(out, Any[job, run_ist, status, message])
    return write_csv(path, COMPUTE_STATUS_HEADERS, out)
end
