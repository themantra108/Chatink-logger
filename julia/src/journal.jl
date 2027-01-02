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

struct ReviewBucketStats
    trades::Int
    win_pct::Float64
    avg_win_r::Float64
    avg_loss_r::Float64
    wlsr::Float64
    profit_factor::Float64
    net_r::Float64
    dp_drag_r::Float64
    avg_slippage_pct::Union{Float64, Nothing}
end

struct WeeklyReviewReport
    as_of::Date
    weekly::ReviewBucketStats
    rolling::ReviewBucketStats
    gate_label::String
    trades_to_next_gate::Int
    latest_regime::String
    latest_breadth_pct::Union{Float64, Nothing}
    signals_fired_7d::Int
    signals_fired_all::Int
end

function _bucket_stats(records, cfg::TrackerConfig)::ReviewBucketStats
    n = length(records)
    n == 0 && return ReviewBucketStats(0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, nothing)
    rs = Float64[]
    dp_rs = Float64[]
    slips = Float64[]
    gw = 0.0
    gl = 0.0
    for (e, trig) in records
        bv = e.entry_price * e.qty
        sv = e.exit_price * e.qty
        p = net_pnl(bv, sv, cfg)
        one_r = (e.entry_price - e.stop_price) * e.qty
        r = one_r > 0.0 ? p / one_r : 0.0
        push!(rs, r)
        push!(dp_rs, one_r > 0.0 ? cfg.charges.dp_charge_per_sell_day_inr / one_r : 0.0)
        if p > 0.0
            gw += p
        else
            gl += abs(p)
        end
        if trig !== nothing && trig > 0.0
            push!(slips, (e.entry_price - trig) / trig * 100.0)
        end
    end
    wins = filter(>(0.0), rs)
    losses = filter(<=(0.0), rs)
    aw = isempty(wins) ? 0.0 : mean(wins)
    al = isempty(losses) ? 0.0 : mean(losses)
    wlsr = al < 0.0 ? aw / abs(al) : (aw > 0.0 ? Inf : 0.0)
    pf = gl == 0.0 ? (gw > 0.0 ? Inf : 0.0) : gw / gl
    avg_slip = isempty(slips) ? nothing : mean(slips)
    return ReviewBucketStats(n, length(wins) / n * 100.0, aw, al, wlsr, pf, mean(rs), mean(dp_rs), avg_slip)
end

"""
    compute_weekly_review(closed_records, cfg; as_of, window_days = 7, latest_regime, latest_breadth_pct, signal_triggers, signals_fired_7d, signals_fired_all)

Compute privacy-safe aggregate weekly & rolling `Trade Journal` feedback metrics against the
`50 / 100 / 250` live trade gates in `docs/ROADMAP.md`. When a closed trade lacks a manual
`Trigger Price`, looks up `(symbol, entry_date)` inside `signal_triggers` from `Signal_Log`.
"""
function compute_weekly_review(
    closed_records,
    cfg::TrackerConfig;
    as_of::Date = Date(now_ist()),
    window_days::Int = 7,
    latest_regime::AbstractString = cfg.rules.active_regime,
    latest_breadth_pct::Union{Float64, Nothing} = nothing,
    signal_triggers::AbstractDict{Tuple{String, Date}, Float64} = Dict{Tuple{String, Date}, Float64}(),
    signals_fired_7d::Int = 0,
    signals_fired_all::Int = 0,
)::WeeklyReviewReport
    enriched = Tuple{JournalEntry, Union{Float64, Nothing}}[]
    for (e, trig) in closed_records
        eff_trig = trig !== nothing ? trig : get(signal_triggers, (uppercase(e.symbol), e.entry_date), nothing)
        push!(enriched, (e, eff_trig))
    end
    cutoff = as_of - Day(window_days)
    wk_recs = [(e, t) for (e, t) in enriched if e.exit_date !== nothing && e.exit_date >= cutoff && e.exit_date <= as_of]
    n_roll = length(enriched)
    gate_label, to_next = if n_roll < 50
        ("Phase 0 (0→50)", 50 - n_roll)
    elseif n_roll < 100
        ("Phase 1 (50→100)", 100 - n_roll)
    elseif n_roll < 250
        ("Phase 2 (100→250)", 250 - n_roll)
    else
        ("Phase 3 (250+)", 0)
    end
    return WeeklyReviewReport(
        as_of,
        _bucket_stats(wk_recs, cfg),
        _bucket_stats(enriched, cfg),
        gate_label,
        to_next,
        String(latest_regime),
        latest_breadth_pct,
        signals_fired_7d,
        signals_fired_all,
    )
end

function format_weekly_review_ntfy(rep::WeeklyReviewReport)::String
    r = rep.rolling
    w = rep.weekly
    slip_s = r.avg_slippage_pct === nothing ? "n/a" : @sprintf("%+.2f%%", r.avg_slippage_pct)
    wlsr_s = isfinite(r.wlsr) ? @sprintf("%.2f", r.wlsr) : "Inf"
    pf_s = isfinite(r.profit_factor) ? @sprintf("%.2f", r.profit_factor) : "Inf"
    br_s = rep.latest_breadth_pct === nothing ? "n/a" : @sprintf("%.1f%%", rep.latest_breadth_pct)
    return @sprintf(
        "Weekly Review (%s) | 7d: %d tr, %+.2fR, %d sig | Rolling %d tr (%.1f%% WR, %s WLSR, PF %s, Net %+.3fR, DP -%.3fR, Slip %s) | %s (%d left) | %s >20D=%s",
        rep.as_of, w.trades, w.net_r, rep.signals_fired_7d, r.trades, r.win_pct, wlsr_s, pf_s, r.net_r, r.dp_drag_r, slip_s,
        rep.gate_label, rep.trades_to_next_gate, rep.latest_regime, br_s,
    )
end

function format_weekly_review_checklist_md(rep::WeeklyReviewReport)::String
    io = IOBuffer()
    fmt_r(s) = begin
        wlsr_s = isfinite(s.wlsr) ? @sprintf("%.2f", s.wlsr) : "Inf"
        pf_s = isfinite(s.profit_factor) ? @sprintf("%.2f", s.profit_factor) : "Inf"
        slip_s = s.avg_slippage_pct === nothing ? "—" : @sprintf("%+.2f%%", s.avg_slippage_pct)
        return (wlsr_s, pf_s, slip_s)
    end
    ww, wp, ws = fmt_r(rep.weekly)
    rw, rp, rs = fmt_r(rep.rolling)
    println(io, "# Weekend Review Checklist — $(rep.as_of) (`v5.3.0`)")
    println(io)
    println(io, "> Private Drive copy generated automatically from read-only `Trade Journal` + `Signal_Log` + `Market Diary`. Never committed to public git.")
    println(io)
    println(io, "- **Regime / Breadth:** `$(rep.latest_regime)` · `% > 20-DMA`: `$(rep.latest_breadth_pct === nothing ? "—" : @sprintf("%.1f%%", rep.latest_breadth_pct))`")
    println(io, "- **Roadmap Gate:** **`$(rep.gate_label)`** (`$(rep.trades_to_next_gate)` trade(s) to next gate) · **Signals Fired:** `$(rep.signals_fired_7d)` (7d) / `$(rep.signals_fired_all)` (rolling)")
    println(io)
    println(io, "| Window | Trades | Win% | Avg Win R | Avg Loss R | WLSR | PF | Net R | DP Drag | Avg Slip |")
    println(io, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    @printf(io, "| Last 7d | %d | %.1f%% | %+.2fR | %+.2fR | %s | %s | **%+.3fR** | -%.3fR | %s |\n",
        rep.weekly.trades, rep.weekly.win_pct, rep.weekly.avg_win_r, rep.weekly.avg_loss_r, ww, wp, rep.weekly.net_r, rep.weekly.dp_drag_r, ws)
    @printf(io, "| Rolling All | %d | %.1f%% | %+.2fR | %+.2fR | %s | %s | **%+.3fR** | -%.3fR | %s |\n",
        rep.rolling.trades, rep.rolling.win_pct, rep.rolling.avg_win_r, rep.rolling.avg_loss_r, rw, rp, rep.rolling.net_r, rep.rolling.dp_drag_r, rs)
    println(io)
    println(io, "## Weekend Audit Checklist")
    println(io, "- [ ] Confirm `100%` of entries waited until `09:45 IST` M30 ORH with `LoD/ATR <= 0.60`")
    println(io, "- [ ] Confirm all exits respected `15:05–15:25 IST` pre-CAS 2.0 window & `-0.67R` 3-stop ladder")
    println(io, "- [ ] Compare realized Avg Win R / Avg Loss R / WLSR against `docs/backtests/duckdb_walkforward_10y.md`")
    println(io, "- [ ] Prune stale Watchlist names & inspect Sunday `guide-watch.yml` / `research-lab.yml` draft PRs")
    return String(take!(io))
end

