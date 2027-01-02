"""
Public-repo safe CSV exporters with strict header privacy enforcement.
Never writes Trade Journal rows, open positions, P&L, capital, risk values, or credentials.
"""

const FORBIDDEN_HEADER_TOKENS = (
    "journal",
    "pnl",
    "p&l",
    "position",
    "capital",
    "risk",
    "password",
    "secret",
    "token",
    "credential",
    "service_account",
)

function _check_headers_public_safe(headers::AbstractVector{<:AbstractString})
    for h in headers
        low = lowercase(h)
        for tok in FORBIDDEN_HEADER_TOKENS
            if occursin(tok, low)
                throw(ArgumentError("Refusing to export CSV with forbidden private header token '$(tok)' in '$(h)'"))
            end
        end
    end
end

function _csv_escape(value)::String
    text = value === nothing ? "" : string(value)
    if occursin(',', text) || occursin('"', text) || occursin('\n', text)
        return "\"" * replace(text, "\"" => "\"\"") * "\""
    end
    return text
end

function write_safe_csv(
    path::AbstractString,
    headers::AbstractVector{<:AbstractString},
    rows::AbstractVector,
)::String
    _check_headers_public_safe(headers)
    mkpath(dirname(abspath(path)))
    open(path, "w") do io
        println(io, join([_csv_escape(h) for h in headers], ","))
        for row in rows
            println(io, join([_csv_escape(x) for x in row], ","))
        end
    end
    return String(path)
end

const SCAN_CANDIDATE_HEADERS = [
    "Rank", "Symbol", "Industry", "Date", "Close", "ADR20%", "ATR14",
    "Ext_50MA_ATR", "Avg_TO_Cr", "RVOL20", "RS_1M_vs_Nifty", "Ret_3M_pct",
    "Off_52W_High_pct", "Ticket", "RS_STS%", "RS_Thrust", "R84", "R90", "R95", "R85",
    "IBD_RS_99", "LoD_ATR", "VARS_D21", "VARS_D50",
]

function write_scan_candidates_csv(path::AbstractString, result::EveningResult)::String
    rows = [
        Any[
            c.rank,
            c.symbol,
            c.industry,
            c.date,
            round(c.close; digits = 2),
            @sprintf("%.2f%%", c.adr20_pct),
            round(c.atr14; digits = 2),
            @sprintf("%.2fx", c.ext_50ma_atr),
            round(c.avg_to_cr; digits = 1),
            c.rvol20 === nothing ? "" : @sprintf("%.2fx", c.rvol20),
            c.rs_1m_vs_nifty === nothing ? "" : round(c.rs_1m_vs_nifty / 100.0; digits = 4),
            c.ret_3m_pct === nothing ? "" : round(c.ret_3m_pct / 100.0; digits = 4),
            c.off_52w_high_pct === nothing ? "" : round(c.off_52w_high_pct / 100.0; digits = 4),
            c.ticket_note,
            c.rs_sts === nothing ? "" : round(c.rs_sts; digits = 4),
            c.rs_thrust === nothing ? "" : round(c.rs_thrust; digits = 4),
            c.screens.r84,
            c.screens.r90,
            c.screens.r95,
            c.screens.r85,
            c.ibd_rs_rating === nothing ? "" : c.ibd_rs_rating,
            c.lod_atr_ratio === nothing ? "" : round(c.lod_atr_ratio; digits = 3),
            c.vars_daily_21 === nothing ? "" : round(c.vars_daily_21; digits = 3),
            c.vars_daily_50 === nothing ? "" : round(c.vars_daily_50; digits = 3),
        ]
        for c in result.candidates
    ]
    return write_safe_csv(path, SCAN_CANDIDATE_HEADERS, rows)
end

const MARKET_DIARY_HEADERS = [
    "AsOf", "Regime", "ValidN", "UniverseN", "NiftyClose", "EW_Ratio",
    "PctGt20DMA", "PctGt50DMA", "PctGt200DMA", "NH_52W", "NL_52W",
    "NiftyUpStreak", "Stage2Candidates", "Notes",
]

function write_market_diary_csv(path::AbstractString, result::EveningResult)::String
    row = Any[
        result.as_of,
        result.regime,
        result.valid_n,
        result.universe_n,
        result.nifty_close === nothing ? "" : result.nifty_close,
        result.ew_ratio === nothing ? "" : result.ew_ratio,
        result.pct20,
        result.pct50,
        result.pct200,
        result.nh_52w,
        result.nl_52w,
        result.nifty_streak === nothing ? "" : result.nifty_streak,
        length(result.candidates),
        result.notes,
    ]
    return write_safe_csv(path, MARKET_DIARY_HEADERS, [row])
end

const COMPUTE_STATUS_HEADERS = ["job", "last run IST", "status", "message"]

function write_compute_status_csv(path::AbstractString, job::AbstractString, status::AbstractString, message::AbstractString; run_ist::AbstractString = format_ist(now_ist()))::String
    return write_safe_csv(path, COMPUTE_STATUS_HEADERS, [Any[job, run_ist, status, message]])
end

const CONFLUENCE_HEADERS = [
    "Rank", "Symbol", "Industry", "Bucket", "ScreenHitCount", "ThemeRSRank",
    "ConfluenceScore", "ScreenHits", "Close", "ADR20_pct", "ATR14",
    "Ext_50MA_ATR", "Avg_TO_Cr", "RVOL50", "RS_1M_vs_Nifty", "VARS",
    "Linearity", "PocketPivot", "AntiChase",
]

function write_confluence_csv(path::AbstractString, report::ConfluenceReport)::String
    rows = [
        Any[
            c.rank, c.symbol, c.industry, c.bucket, c.screen_hit_count, c.theme_rs_rank,
            c.confluence_score, join(c.screen_hits, "|"), c.close,
            c.adr20_pct === nothing ? "" : c.adr20_pct,
            c.atr14 === nothing ? "" : c.atr14,
            c.ext_50ma_atr === nothing ? "" : c.ext_50ma_atr,
            c.avg_to_cr === nothing ? "" : c.avg_to_cr,
            c.rvol50 === nothing ? "" : c.rvol50,
            c.rs_1m_vs_nifty === nothing ? "" : c.rs_1m_vs_nifty,
            c.vars === nothing ? "" : c.vars,
            c.linearity === nothing ? "" : c.linearity,
            c.pocket_pivot, c.anti_chase.label,
        ]
        for c in report.ranked_candidates
    ]
    return write_safe_csv(path, CONFLUENCE_HEADERS, rows)
end

const WATCHLIST_BUCKET_HEADERS = [
    "Bucket", "BucketRank", "Symbol", "Theme", "Close", "ScreenHitCount",
    "ThemeRSRank", "ConfluenceScore", "AntiChase", "Detail",
]

function write_watchlist_buckets_csv(path::AbstractString, report::ConfluenceReport)::String
    rows = Vector{Any}[]
    for (label, list) in (
        ("FOCUS", report.focus),
        ("STALKING", report.stalking),
        ("EPISODIC_PIVOT", report.episodic_pivots),
    )
        for (i, c) in enumerate(list)
            push!(rows, Any[label, i, c.symbol, c.industry, c.close, c.screen_hit_count, c.theme_rs_rank, c.confluence_score, c.anti_chase.label, c.detail])
        end
    end
    for t in report.top_themes
        push!(rows, Any["TOP_5_THEME", t.rank, t.industry, t.industry, "", t.stocks, t.rank, t.rs_sts_pct === nothing ? "" : t.rs_sts_pct, "OK", @sprintf("%.1f%% >50D | %.1f%% >20D", t.pct_gt_50dma, t.pct_gt_20dma)])
    end
    return write_safe_csv(path, WATCHLIST_BUCKET_HEADERS, rows)
end

const THEME_HEADERS = [
    "Rank", "Industry", "Stocks", "PctGt50DMA", "PctGt20DMA",
    "Med_1M_Ret_pct", "Med_3M_Ret_pct", "RS_STS_pct", "RS_Thrust",
]

function write_themes_csv(path::AbstractString, report::ConfluenceReport)::String
    rows = [
        Any[
            t.rank, t.industry, t.stocks, t.pct_gt_50dma, t.pct_gt_20dma,
            t.med_1m_ret === nothing ? "" : t.med_1m_ret,
            t.med_3m_ret === nothing ? "" : t.med_3m_ret,
            t.rs_sts_pct === nothing ? "" : t.rs_sts_pct,
            t.rs_thrust === nothing ? "" : t.rs_thrust,
        ]
        for t in report.all_themes
    ]
    return write_safe_csv(path, THEME_HEADERS, rows)
end

const LIVE_QUOTE_HEADERS = [
    "Window", "Symbol", "Category", "Tier", "Stage2", "LTP", "Ext_50MA_ATR",
    "ADR20_pct", "Avg_TO_Cr", "PVol", "M30_ORH", "M30_OK", "DayLow", "VARS", "RunIST",
]

function write_live_quotes_csv(path::AbstractString, payload::LivePayload; window::AbstractString = "INTRADAY")::String
    rows = [
        Any[
            window, q.symbol, q.category, q.tier, q.stage2,
            q.ltp === nothing ? "" : round(q.ltp; digits = 2),
            q.ext_50 === nothing ? "" : round(q.ext_50; digits = 2),
            q.adr20_pct === nothing ? "" : round(q.adr20_pct; digits = 2),
            q.avg_rupee_cr === nothing ? "" : round(q.avg_rupee_cr; digits = 1),
            q.pvol === nothing ? "" : round(q.pvol; digits = 2),
            q.m30.ok ? round(q.m30.orh; digits = 2) : "",
            q.m30.ok,
            q.day_low === nothing ? "" : round(q.day_low; digits = 2),
            q.vars === nothing ? "" : round(q.vars; digits = 2),
            payload.run_ist,
        ]
        for q in payload.scanner
    ]
    return write_safe_csv(path, LIVE_QUOTE_HEADERS, rows)
end

const EOD_CACHE_HEADERS = [
    "Symbol", "Industry", "Date", "Close", "ADR20_pct", "ATR14",
    "Ext_50MA_ATR", "Avg_TO_Cr", "Stage2", "SMA10", "SMA20", "SMA50", "SMA200",
]

function write_eod_cache_csv(path::AbstractString, metrics::AbstractVector{StockMetrics})::String
    rows = [
        Any[
            m.symbol, m.industry, m.date, round(m.close; digits = 2),
            m.adr20_pct === nothing ? "" : round(m.adr20_pct; digits = 2),
            m.atr14 === nothing ? "" : round(m.atr14; digits = 2),
            m.ext_50ma_atr === nothing ? "" : round(m.ext_50ma_atr; digits = 2),
            m.avg_to_cr === nothing ? "" : round(m.avg_to_cr; digits = 1),
            m.stage2,
            m.sma10 === nothing ? "" : round(m.sma10; digits = 2),
            m.sma20 === nothing ? "" : round(m.sma20; digits = 2),
            m.sma50 === nothing ? "" : round(m.sma50; digits = 2),
            m.sma200 === nothing ? "" : round(m.sma200; digits = 2),
        ]
        for m in metrics
    ]
    return write_safe_csv(path, EOD_CACHE_HEADERS, rows)
end

const EOD_BARS_HEADERS = ["Symbol", "Date", "Open", "High", "Low", "Close", "Volume"]

"""Write full trailing OHLCV bars (`Symbol,Date,Open,High,Low,Close,Volume`) for benchmarks + liquid survivors."""
function write_eod_bars_csv(
    path::AbstractString,
    benches::AbstractDict{String, <:OHLCVSeries},
    metrics::AbstractVector{StockMetrics},
)::String
    mkpath(dirname(abspath(path)))
    open(path, "w") do io
        println(io, join(EOD_BARS_HEADERS, ','))
        seen = Set{String}()
        for bm in sort!(collect(keys(benches)))
            s = benches[bm]
            push!(seen, bm)
            for i in eachindex(s.dates)
                @printf(io, "%s,%s,%.4f,%.4f,%.4f,%.4f,%.1f\n",
                    bm, s.dates[i], s.open[i], s.high[i], s.low[i], s.close[i], s.volume[i])
            end
        end
        for m in metrics
            m.symbol in seen && continue
            push!(seen, m.symbol)
            s = m.history
            for i in eachindex(s.dates)
                @printf(io, "%s,%s,%.4f,%.4f,%.4f,%.4f,%.1f\n",
                    m.symbol, s.dates[i], s.open[i], s.high[i], s.low[i], s.close[i], s.volume[i])
            end
        end
    end
    return String(path)
end


