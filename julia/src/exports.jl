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
