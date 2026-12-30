"""
Trade Journal exit cues, trade stats, and industry concentration warnings.
Private journal data must never be written to the public `data` branch.
Implements:
  JS-EXIT-02, JS-EXIT-03, JS-EXIT-04, JS-EXIT-05, JS-STALL-01, JS-INDUSTRY-01.
"""

struct JournalEntry
    entry_date::Date
    symbol::String
    entry_price::Float64
    stop_price::Float64
    qty::Int
    exit_date::Union{Date, Nothing}
    exit_price::Union{Float64, Nothing}
    status::String # "OPEN" or "CLOSED"
    grade::String  # "A", "B", "C", etc.
    industry::String
end

JournalEntry(;
    entry_date::Date,
    symbol::AbstractString,
    entry_price::Real,
    stop_price::Real,
    qty::Int,
    exit_date::Union{Date, Nothing} = nothing,
    exit_price::Union{Real, Nothing} = nothing,
    status::AbstractString = "OPEN",
    grade::AbstractString = "",
    industry::AbstractString = "",
) = JournalEntry(
    entry_date,
    uppercase(strip(symbol)),
    Float64(entry_price),
    Float64(stop_price),
    qty,
    exit_date,
    exit_price === nothing ? nothing : Float64(exit_price),
    uppercase(strip(status)),
    strip(grade),
    strip(industry),
)

struct ExitCue
    symbol::String
    days_held::Int
    cue::String
    t3_target::Union{Float64, Nothing}
    trail_10dma::Union{Float64, Nothing}
    stall_cue::String
    ltp::Union{Float64, Nothing}
end

"""
    cue_for_entry(entry, quote, today, holidays, cfg) -> ExitCue

Compute exit management cues for an open position:
- `<10-DMA BREACH!` when prior close < 10-DMA (JS-EXIT-03)
- Day-0: cut 50% if LoD breached
- T+1/T+2: trim 1/3 at +2R (JS-EXIT-05)
- T+3: cut 1/3 if flat; move stop to BE (JS-EXIT-02)
- T+4+ Durable: trail 10-DMA / add on strength (JS-EXIT-03)
- T3 scale-out target = 50-DMA + 8 * ATR14 (JS-EXIT-04)
- Stall cue when held >= 3 trading days and gain < +0.5R (JS-STALL-01)
"""
function cue_for_entry(
    entry::JournalEntry,
    lq::Union{LiveQuote, Nothing},
    today::Date,
    holidays::AbstractVector{Date},
    cfg::TrackerConfig,
)::ExitCue
    if isempty(entry.symbol) || entry.status != "OPEN"
        return ExitCue(entry.symbol, 0, "", nothing, nothing, "", nothing)
    end
    days = trading_days_held(entry.entry_date, today, holidays)
    ltp = lq === nothing ? nothing : lq.ltp
    trail = lq === nothing ? nothing : lq.sma10
    prev = lq === nothing ? nothing : lq.prev_close
    sma50 = lq === nothing ? nothing : lq.sma50
    atr = lq === nothing ? nothing : lq.atr14
    t3 = (sma50 !== nothing && atr !== nothing) ? (sma50 + 8.0 * atr) : nothing

    cue = if prev !== nothing && trail !== nothing && prev < trail
        "EXIT — <10-DMA BREACH!"
    elseif days <= 0
        "Day-0: cut 50% if LoD breached"
    elseif days <= 2
        "T+1/T+2: trim 1/3 at +2R"
    elseif days == 3
        "T+3: cut 1/3 if flat; move stop to BE"
    else
        "T+4+ Durable: Trail 10-DMA / Add on Strength"
    end

    stall = ""
    risk = entry.entry_price - entry.stop_price
    if risk > 0 && ltp !== nothing
        gained_r = (ltp - entry.entry_price) / risk
        if days >= cfg.rules.stall_min_days && gained_r < cfg.rules.stall_max_r
            stall = "Consider early trim — stalled"
        end
    end

    return ExitCue(entry.symbol, days, cue, t3, trail, stall, ltp)
end

function asset_type(symbol::AbstractString; category::AbstractString = "")::String
    sym = uppercase(strip(symbol))
    isempty(sym) && return ""
    if occursin("ETF", category) || endswith(sym, "BEES") || endswith(sym, "ETF") || sym in ("MON100", "EQUAL50ADD")
        return "ETF"
    end
    return "Stock"
end

struct TradeSummary
    trades::Int
    wins::Int
    win_rate::Union{Float64, Nothing}
    net_pnl::Float64
    avg_r::Union{Float64, Nothing}
    profit_factor::Union{Float64, Nothing}
    max_losing_streak::Int
end

function summarize_closed_trades(entries::AbstractVector{JournalEntry}, cfg::TrackerConfig)::TradeSummary
    closed = [e for e in entries if e.status == "CLOSED" && e.exit_price !== nothing]
    n = length(closed)
    n == 0 && return TradeSummary(0, 0, nothing, 0.0, nothing, nothing, 0)

    pnls = Float64[]
    rs = Float64[]
    for e in closed
        bv = e.entry_price * e.qty
        sv = e.exit_price * e.qty
        p = net_pnl(bv, sv, cfg)
        push!(pnls, p)
        one_r = (e.entry_price - e.stop_price) * e.qty
        push!(rs, one_r > 0 ? p / one_r : 0.0)
    end

    wins = count(>(0.0), pnls)
    gross_win = sum(filter(>(0.0), pnls); init = 0.0)
    gross_loss = abs(sum(filter(<=(0.0), pnls); init = 0.0))
    pf = gross_loss == 0.0 ? (gross_win > 0.0 ? Inf : nothing) : gross_win / gross_loss

    streak = 0
    best_streak = 0
    for p in pnls
        if p <= 0.0
            streak += 1
            best_streak = max(best_streak, streak)
        else
            streak = 0
        end
    end

    return TradeSummary(n, wins, wins / n, sum(pnls), mean(rs), pf, best_streak)
end

"""
    industry_guard_warnings(focus, open_positions; threshold = 2) -> Dict{String, Vector{String}}

JS-INDUSTRY-01: Warn (never block) when 2 or more unique names share an industry
across the Focus list and open positions.
"""
function industry_guard_warnings(
    focus::AbstractVector{FocusItem},
    open_positions::AbstractVector{JournalEntry};
    threshold::Int = 2,
)::Dict{String, Vector{String}}
    by_industry = Dict{String, Vector{String}}()
    seen = Set{String}()
    for item in focus
        ind = strip(item.industry)
        isempty(ind) && continue
        sym = uppercase(item.symbol)
        sym in seen && continue
        push!(seen, sym)
        push!(get!(by_industry, ind, String[]), sym)
    end
    for pos in open_positions
        pos.status == "OPEN" || continue
        ind = strip(pos.industry)
        isempty(ind) && continue
        sym = uppercase(pos.symbol)
        sym in seen && continue
        push!(seen, sym)
        push!(get!(by_industry, ind, String[]), sym)
    end
    return Dict(ind => syms for (ind, syms) in by_industry if length(syms) >= threshold)
end
