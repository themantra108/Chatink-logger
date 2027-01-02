"""
9:45 M30 ORH execution queue and all Jeff Sun entry/sizing/risk gates.
Implements:
  JS-LOD-01, JS-LOD-02, JS-ENTRY-01, JS-ENTRY-02, JS-ENTRY-03,
  JS-STOP-01, JS-SIZE-01, JS-RVOL-01, JS-RVOL-03, JS-GAP-01,
  JS-MACRO-01, JS-EARN-01, JS-CHART-01, JS-EXIT-01, JS-REGIME-01,
  JS-DEATH-01.
"""

struct M30Result
    ok::Bool
    orh::Union{Float64, Nothing}
    orl::Union{Float64, Nothing}
    close::Union{Float64, Nothing}
    volume::Union{Float64, Nothing}
    error::String
end

M30Result(; ok::Bool = false, orh = nothing, orl = nothing, close = nothing, volume = nothing, error::AbstractString = "") =
    M30Result(ok, orh, orl, close, volume, String(error))

struct FocusItem
    symbol::String
    industry::String
    earnings::String
    earnings_checked::Union{Date, Nothing}
    chart_gate::String
    gap_resistance::String
end

FocusItem(
    symbol::AbstractString;
    industry::AbstractString = "",
    earnings::AbstractString = "None in 10d",
    earnings_checked::Union{Date, Nothing} = nothing,
    chart_gate::AbstractString = "A-Rated (VCP+Linear)",
    gap_resistance::AbstractString = "N",
) = FocusItem(uppercase(strip(symbol)), String(industry), String(earnings), earnings_checked, String(chart_gate), uppercase(strip(gap_resistance)))

struct MacroEvent
    date::Date
    label::String
    market::String # "IN" or "US"
end

struct LiveQuote
    symbol::String
    category::String
    tier::String
    stage2::Bool
    ext_50::Union{Float64, Nothing}
    adr20_pct::Union{Float64, Nothing}
    ret_1m_pct::Union{Float64, Nothing}
    off_52w_pct::Union{Float64, Nothing}
    ltp::Union{Float64, Nothing}
    avg_rupee_cr::Union{Float64, Nothing}
    sma10::Union{Float64, Nothing}
    sma50::Union{Float64, Nothing}
    sma200::Union{Float64, Nothing}
    prev_close::Union{Float64, Nothing}
    above_50::Bool
    above_200::Bool
    rising_200::Bool
    atr14::Union{Float64, Nothing}
    vars::Union{Float64, Nothing}
    day_high::Union{Float64, Nothing}
    day_low::Union{Float64, Nothing}
    volume::Union{Float64, Nothing}
    avg_vol20::Union{Float64, Nothing}
    pvol::Union{Float64, Nothing}
    m30::M30Result
end

struct QueueContext
    today::Date
    now_ist::DateTime
    holidays::Vector{Date}
    one_r::Float64
    max_pos_inr::Float64
    death_cross::String
    nifty_ext::Union{Float64, Nothing}
    entries_today::Int
    macro_block::Bool
    exec_mode::String
    run_ist::String
end

function QueueContext(;
    today::Date,
    now_ist::DateTime = DateTime(today, Time(10, 0)),
    holidays::Vector{Date} = Date[],
    one_r::Real,
    max_pos_inr::Real,
    death_cross::AbstractString = "CLEAR",
    nifty_ext::Union{Real, Nothing} = nothing,
    entries_today::Int = 0,
    macro_block::Bool = false,
    exec_mode::AbstractString = "9:45 AM ORH",
    run_ist::AbstractString = format_ist(now_ist),
)
    return QueueContext(
        today,
        now_ist,
        holidays,
        Float64(one_r),
        Float64(max_pos_inr),
        String(death_cross),
        nifty_ext === nothing ? nothing : Float64(nifty_ext),
        entries_today,
        macro_block,
        String(exec_mode),
        String(run_ist),
    )
end

struct QueueRow
    symbol::String
    verdict::String
    qty::Union{Int, Nothing}
    s1::Union{Float64, Nothing}
    s2::Union{Float64, Nothing}
    lod::Union{Float64, Nothing}
    t1::Union{Float64, Nothing}
    kite_order::String
    pvol::Union{Float64, Nothing}
    lod_pct_atr::Union{Float64, Nothing}
    ltp::Union{Float64, Nothing}
    max_entry::Union{Float64, Nothing}
    trigger::Union{Float64, Nothing}
    gtt_cap::Union{Float64, Nothing}
    run_ist::String
end

"""
    earnings_ok(item, today, holidays; valid_days = 5) -> (ok::Bool, reason::String)

JS-EARN-01: A `None in 10d` earnings check expires after 5 trading days.
A dated earnings day within the next 10 calendar days raises a warning/block.
"""
function earnings_ok(
    item::FocusItem,
    today::Date,
    holidays::AbstractVector{Date};
    valid_days::Int = 5,
)::Tuple{Bool, String}
    text = strip(item.earnings)
    upper = uppercase(text)
    earn_day = _parse_iso_date(text)
    if upper == "NONE IN 10D"
        checked = item.earnings_checked
        if checked !== nothing && checked <= today && trading_days_between(checked, today, holidays) <= valid_days
            return (true, "")
        end
        return (false, "BLOCK — EARNINGS DATE")
    end
    if earn_day !== nothing && (earn_day < today || earn_day > today + Day(10))
        return (true, "")
    end
    if earn_day !== nothing
        return (false, "WARN — EARNINGS")
    end
    return (false, "BLOCK — EARNINGS DATE")
end

"""
    macro_blocks(events, today, holidays) -> Bool

JS-MACRO-01: An IN macro event today or next trading session blocks a GO.
A US release blocks the NSE session on that date (or prior trading day if closed).
"""
function macro_blocks(events::AbstractVector{MacroEvent}, today::Date, holidays::AbstractVector{Date})::Bool
    nxt = next_trading_day(today, holidays)
    for ev in events
        mkt = uppercase(strip(ev.market))
        if mkt == "IN" && (ev.date == today || ev.date == nxt)
            return true
        end
        if mkt == "US"
            session = is_trading_day(ev.date, holidays) ? ev.date : prev_trading_day(ev.date, holidays)
            session == today && return true
        end
    end
    return false
end

"""
    death_cross_status(sma10, sma20, channel_flag) -> String

JS-DEATH-01: Stand aside when 10-DMA < 20-DMA and descending channel flag is `YES`.
"""
function death_cross_status(
    sma10::Union{Real, Nothing},
    sma20::Union{Real, Nothing},
    channel_flag::AbstractString,
)::String
    (sma10 === nothing || sma20 === nothing) && return "DATA_MISSING — CHECK NIFTY FEED"
    if Float64(sma10) < Float64(sma20) && uppercase(strip(channel_flag)) == "YES"
        return "STAND ASIDE — DEATH CROSS"
    end
    return "CLEAR"
end

function queue_symbols(focus::AbstractVector{FocusItem}, scanner::AbstractVector{LiveQuote}, cfg::TrackerConfig)::Vector{String}
    names = [item.symbol for item in focus]
    equity_cap = dispatch_rule(cfg, "Equity").max_ext_50ma_atr
    for row in scanner
        occursin("ETF", row.category) || continue
        row.tier == "FOCUS READY" || continue
        row.symbol in names && continue
        if row.ext_50 !== nothing && row.ext_50 > equity_cap
            continue
        end
        push!(names, row.symbol)
    end
    return length(names) > 15 ? names[1:15] : names
end

function _queue_verdict(
    lq::LiveQuote,
    focus_item::Union{FocusItem, Nothing},
    cfg::TrackerConfig,
    ctx::QueueContext;
    is_etf::Bool,
    trigger::Union{Float64, Nothing},
    lod::Union{Float64, Nothing},
    lod_pct::Union{Float64, Nothing},
    qty::Union{Int, Nothing},
    proxy::Bool
)::String
    verdict = ""
    if !is_etf && lq.tier != "FOCUS READY"
        verdict = "SCANNER: $(isempty(lq.tier) ? "UNSCANNED" : lq.tier)"
    elseif !is_etf && focus_item === nothing
        verdict = "NOT IN FOCUS LIST"
    elseif !is_etf
        ok, reason = earnings_ok(
            focus_item,
            ctx.today,
            ctx.holidays;
            valid_days = cfg.rules.earnings_check_valid_trading_days,
        )
        ok || (verdict = reason)
    end

    if isempty(verdict)
        if trigger === nothing || lod === nothing
            verdict = "WARN — PRICE FEED"
        elseif trigger <= lod
            verdict = "CHECK <= LoD"
        elseif startswith(ctx.death_cross, "DATA_MISSING")
            verdict = "WARN — NIFTY FEED"
        elseif startswith(ctx.death_cross, "STAND ASIDE")
            verdict = "HOLD — DEATH CROSS"
        elseif lod_pct !== nothing && lod_pct > cfg.rules.lod_cap_atr
            pct_int = round(Int, cfg.rules.lod_cap_atr * 100)
            verdict = "ABORT (>$(pct_int)%)"
        else
            req_rvol = dispatch_rule(cfg, lq.category).require_rvol
            if req_rvol && (lq.pvol === nothing || lq.pvol < cfg.rules.min_rvol)
                verdict = "WAIT RVOL"
            elseif qty === nothing || qty < 1
                verdict = "SKIP (TICKET)"
            elseif !is_etf && focus_item.chart_gate != "A-Rated (VCP+Linear)"
                verdict = "SKIP — CHART GATE"
            else
                verdict = "GO — KITE CNC"
            end
        end
    end

    t = Time(ctx.now_ist)
    open_t = parse_hhmm(cfg.session.open)
    close_t = parse_hhmm(cfg.session.close)
    orh_t = parse_hhmm(cfg.session.orh_ready)
    trading_today = is_trading_day(ctx.today, ctx.holidays)
    outside = !trading_today || t < open_t || t > close_t

    if proxy && outside
        if startswith(verdict, "ABORT")
            verdict = "FULL-DAY PROXY " * verdict
        elseif verdict == "GO — KITE CNC"
            verdict = "FULL-DAY PROXY — NO ORDER"
        end
    end

    if verdict in ("GO — KITE CNC", "FULL-DAY PROXY — NO ORDER") &&
       ctx.nifty_ext !== nothing &&
       ctx.nifty_ext > cfg.rules.nifty_extension_pause_atr
        cap_val = cfg.rules.nifty_extension_pause_atr
        cap_str = isinteger(cap_val) ? string(Int(cap_val)) : string(cap_val)
        verdict = "PAUSE NEW RISK (NIFTY >$(cap_str)x ATR)"
    end

    is_go = verdict in ("GO — KITE CNC", "FULL-DAY PROXY — NO ORDER")
    if is_go && trading_today && t < orh_t
        verdict = "WAIT — BEFORE 09:45"
    elseif is_go && ctx.entries_today >= cfg.rules.max_new_entries_per_session
        verdict = "3/3 — NO NEW ENTRIES"
    elseif is_go && focus_item !== nothing && focus_item.gap_resistance == "Y"
        verdict = "NO GO — GAP RESISTANCE"
    end

    if proxy && trading_today && open_t <= t <= close_t
        verdict = verdict * " (DAY-HIGH PROXY)"
    end

    if ctx.macro_block && (startswith(verdict, "GO — KITE CNC") || startswith(verdict, "FULL-DAY PROXY — NO ORDER"))
        verdict = "NO NEW — MACRO EVENT"
    end

    return verdict
end

"""
    round_nse_tick(p::Real) -> Float64

Round a price to the NSE Cash Market 6-tier tick size (`NSE/CMTR/67133` & `NSE/CMTR/76441`):
`< ₹250 → ₹0.01`, `≤ ₹1,000 → ₹0.05`, `≤ ₹5,000 → ₹0.10`,
`≤ ₹10,000 → ₹0.50`, `≤ ₹20,000 → ₹1.00`, `> ₹20,000 → ₹5.00`.
"""
function round_nse_tick(p::Real)::Float64
    x = Float64(p)
    tick = x < 250.0 ? 0.01 :
           x <= 1000.0 ? 0.05 :
           x <= 5000.0 ? 0.10 :
           x <= 10000.0 ? 0.50 :
           x <= 20000.0 ? 1.00 : 5.00
    return round(round(x / tick, RoundNearestTiesAway) * tick; digits = 2)
end

"""
    build_queue_row(symbol, lq, focus_item, cfg, ctx) -> QueueRow

Evaluate one Focus / ETF candidate across all Jeff Sun entry, stop-ladder, sizing, and gate rules.
"""
function build_queue_row(
    symbol::AbstractString,
    lq::Union{LiveQuote, Nothing},
    focus_item::Union{FocusItem, Nothing},
    cfg::TrackerConfig,
    ctx::QueueContext,
)::QueueRow
    sym = uppercase(strip(symbol))
    if lq === nothing
        return QueueRow(sym, "NOT IN SCANNER", nothing, nothing, nothing, nothing, nothing, "—", nothing, nothing, nothing, nothing, nothing, nothing, ctx.run_ist)
    end

    is_etf = occursin("ETF", lq.category)
    trigger = lq.m30.ok ? lq.m30.orh : nothing
    proxy = trigger === nothing
    proxy && (trigger = lq.day_high)
    lod = lq.day_low
    atr = lq.atr14
    ltp = lq.ltp

    max_entry = (lod !== nothing && atr !== nothing) ? (lod + cfg.rules.lod_cap_atr * atr) : nothing
    lod_pct = (trigger !== nothing && lod !== nothing && atr !== nothing && atr > 0) ? ((trigger - lod) / atr) : nothing

    qty = nothing
    s1 = nothing
    s2 = nothing
    t1 = nothing
    gtt = nothing
    trig_out = trigger === nothing ? nothing : round_nse_tick(trigger)
    lod_out = lod === nothing ? nothing : round_nse_tick(lod)

    if trigger !== nothing && lod !== nothing && trigger > lod && ctx.one_r > 0 && ctx.max_pos_inr > 0
        risk = trigger - lod
        qty_risk = floor(Int, ctx.one_r / risk)
        qty_cap = floor(Int, ctx.max_pos_inr / trigger)
        qty = min(qty_risk, qty_cap)
        s1 = round_nse_tick(trigger - risk / 3.0)
        s2 = round_nse_tick(trigger - 2.0 * risk / 3.0)
        t1 = trigger + 2.0 * risk
        raw_gtt = round_nse_tick(trigger * 1.005)
        gtt = round_nse_tick(max_entry !== nothing ? min(raw_gtt, max_entry) : raw_gtt)
    end

    verdict = _queue_verdict(
        lq,
        focus_item,
        cfg,
        ctx;
        is_etf = is_etf,
        trigger = trigger,
        lod = lod,
        lod_pct = lod_pct,
        qty = qty,
        proxy = proxy,
    )

    kite = "—"
    if startswith(verdict, "GO — KITE CNC") && qty !== nothing && trig_out !== nothing && lod_out !== nothing && t1 !== nothing && gtt !== nothing
        if ctx.exec_mode == "3:15 PM EOD"
            kite = @sprintf("BUY %d @ MKT/LMT <=₹%.1f | OCO SL:₹%.1f T1:₹%.1f", qty, gtt, lod_out, t1)
        else
            third = floor(Int, qty / 3)
            kite = @sprintf(
                "BUY %d TRIG:₹%.1f CAP:₹%.1f | S1:₹%.1f S2:₹%.1f S3:₹%.1f | 1/3(%d) T1:₹%.1f",
                qty, trig_out, gtt, s1, s2, lod_out, third, t1,
            )
        end
    end

    return QueueRow(sym, verdict, qty, s1, s2, lod_out, t1, kite, lq.pvol, lod_pct, ltp, max_entry, trig_out, gtt, ctx.run_ist)
end

function build_queue(
    focus::AbstractVector{FocusItem},
    scanner::AbstractVector{LiveQuote},
    cfg::TrackerConfig,
    ctx::QueueContext,
)::Vector{QueueRow}
    by_sym = Dict{String, LiveQuote}(uppercase(q.symbol) => q for q in scanner)
    focus_by = Dict{String, FocusItem}(uppercase(f.symbol) => f for f in focus)
    return [
        build_queue_row(sym, get(by_sym, sym, nothing), get(focus_by, sym, nothing), cfg, ctx)
        for sym in queue_symbols(focus, scanner, cfg)
    ]
end
