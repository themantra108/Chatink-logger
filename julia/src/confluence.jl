"""
Jeff Sun Confluence Ranking, 4-Bucket Watchlist Feeds, Anti-Chase Flags,
Theme/Sector RS_STS% Leadership, and 15:05 IST Closing-Window Exit Evaluator.

All logic is 100% deterministic pure Julia — zero LLM calls required for daily operation.
"""

struct ThemeRank
    rank::Int
    industry::String
    stocks::Int
    pct_gt_50dma::Float64
    pct_gt_20dma::Float64
    med_1m_ret::Union{Float64, Nothing}
    med_3m_ret::Union{Float64, Nothing}
    rs_sts_pct::Union{Float64, Nothing}
    rs_thrust::Union{Float64, Nothing}
end

struct AntiChaseFlags
    up_days_streak::Int
    up_days_4plus::Bool
    dma20_rejection::Bool
    days_to_earnings::Union{Int, Nothing}
    earnings_within_5d::Bool
    days_since_pivot::Union{Int, Nothing}
    missed_pivot::Bool
    has_any_flag::Bool
    label::String
end

struct ConfluenceCandidate
    rank::Int
    symbol::String
    industry::String
    close::Float64
    adr20_pct::Union{Float64, Nothing}
    atr14::Union{Float64, Nothing}
    ext_50ma_atr::Union{Float64, Nothing}
    avg_to_cr::Union{Float64, Nothing}
    rvol50::Union{Float64, Nothing}
    rs_1m_vs_nifty::Union{Float64, Nothing}
    vars::Union{Float64, Nothing}
    linearity::Union{Float64, Nothing}
    pocket_pivot::Bool
    screen_hits::Vector{String}
    screen_hit_count::Int
    theme_rs_rank::Int
    confluence_score::Float64
    anti_chase::AntiChaseFlags
    bucket::String  # "FOCUS", "STALKING", "EPISODIC_PIVOT", or "CANDIDATE"
    detail::String
end

struct ConfluenceReport
    as_of::Union{Date, Nothing}
    scanned_n::Int
    ranked_candidates::Vector{ConfluenceCandidate}
    focus::Vector{ConfluenceCandidate}           # <= 5 highest-confluence A-rated setups
    stalking::Vector{ConfluenceCandidate}        # tight / base-building watchlist
    episodic_pivots::Vector{ConfluenceCandidate} # gap-up / pocket pivot / intraday reversal
    top_themes::Vector{ThemeRank}                # Top 5 themes ranked by RS_STS% (>=5 stocks, no Healthcare/Pharma/Biotech)
    all_themes::Vector{ThemeRank}
end

"""
    days_since_pivot(raw_series; breakout_window = 20, lookback_days = 10) -> Union{Int, Nothing}

Implements `JS-CHASE-01` ("never chase a missed pivot, even if only a day late").
Scans the trailing `lookback_days` sessions for the most recent decisive pivot breakout
where `close[i]` closes above the prior `breakout_window`-day highest high (`high[i-W:i-1]`)
with expanding volume (`volume[i] > 1.2 * avg_vol20` or prior close was below that pivot).
Returns:
- `0` if the pivot triggered on the latest session (actionable),
- `k > 0` if the pivot occurred `k` sessions ago (missed pivot -> flag `CHASE(P+kd)`),
- `nothing` if no breakout pivot occurred within `lookback_days`.
"""
function days_since_pivot(
    raw_series::OHLCVSeries;
    breakout_window::Int = 20,
    lookback_days::Int = 10,
)::Union{Int, Nothing}
    s = filter_valid(raw_series)
    n = length(s)
    n < breakout_window + 2 && return nothing
    start_i = max(breakout_window + 1, n - lookback_days + 1)
    # Scan forward to anchor on the origin breakout pivot (so creeping follow-through bars stay flagged CHASE(P+kd)!)
    for i in start_i:n
        prev_hi = maximum(@view s.high[(i - breakout_window):(i - 1)])
        broke_now = s.close[i] > prev_hi
        was_below = s.close[i - 1] <= prev_hi
        if broke_now && was_below
            return n - i
        end
    end
    return nothing
end

"""
    consecutive_up_days(series) -> Int

Count trailing consecutive higher-close sessions for an individual stock (anti-chase check).
"""
function consecutive_up_days(raw_series::OHLCVSeries)::Int
    s = filter_valid(raw_series)
    n = length(s)
    n < 2 && return 0
    streak = 0
    for i in n:-1:2
        if s.close[i] > s.close[i - 1]
            streak += 1
        else
            break
        end
    end
    return streak
end

"""
    detect_dma20_rejection(series) -> Bool

Detect a 20-DMA rejection candle: high tests or pokes above the 20-DMA (`high >= 0.995 * sma20`),
close finishes below the 20-DMA, and close sits in the lower half of the session's range.
"""
function detect_dma20_rejection(raw_series::OHLCVSeries)::Bool
    s = filter_valid(raw_series)
    n = length(s)
    n < 21 && return false
    sma20 = sma_last(s.close, 20)
    isnothing(sma20) && return false
    rng = s.high[n] - s.low[n]
    rng > 0.0 || return false
    touched = s.high[n] >= sma20 * 0.995
    closed_below = s.close[n] < sma20
    lower_half = (s.close[n] - s.low[n]) / rng <= 0.50
    return touched && closed_below && lower_half
end

"""
    compute_anti_chase_flags(series; today = ..., earnings_date = nothing) -> AntiChaseFlags

Compute deterministic anti-chase guardrails:
1. `4+ up-days` (consecutive green closes >= 4)
2. `20-DMA rejection` (rejected below 20-DMA in lower half of bar)
3. `upcoming earnings within 5 days` (when an earnings date is supplied)
4. `JS-CHASE-01` missed pivot (`days_since_pivot > 0`)
"""
function compute_anti_chase_flags(
    raw_series::OHLCVSeries;
    today::Union{Date, Nothing} = nothing,
    earnings_date::Union{Date, Nothing} = nothing,
)::AntiChaseFlags
    streak = consecutive_up_days(raw_series)
    up4 = streak >= 4
    rej20 = detect_dma20_rejection(raw_series)
    dte = nothing
    earn5 = false
    if !isnothing(earnings_date)
        ref_day = !isnothing(today) ? today : (isempty(raw_series) ? nothing : raw_series.dates[end])
        if !isnothing(ref_day)
            d = Dates.value(earnings_date - ref_day)
            dte = d
            earn5 = (0 <= d <= 5)
        end
    end
    dsp = days_since_pivot(raw_series)
    missed = !isnothing(dsp) && dsp > 0
    parts = String[]
    up4 && push!(parts, "4+UP($(streak)d)")
    rej20 && push!(parts, "20DMA-REJ")
    earn5 && push!(parts, "EARN<=5D($(dte)d)")
    missed && push!(parts, "CHASE(P+$(dsp)d)")
    lbl = isempty(parts) ? "OK" : join(parts, " | ")
    return AntiChaseFlags(streak, up4, rej20, dte, earn5, dsp, missed, !isempty(parts), lbl)
end

"""
    compute_theme_rankings(metrics, nifty) -> Vector{ThemeRank}

Rank NSE industries/themes by `RS_STS%` (25-reading percentile rank of median close/Nifty ratio),
`% > 50-DMA`, and median 1M return.
"""
function compute_theme_rankings(
    metrics::AbstractVector{StockMetrics},
    nifty::Union{OHLCVSeries, Nothing},
)::Vector{ThemeRank}
    groups = Dict{String, Vector{StockMetrics}}()
    for m in metrics
        isempty(strip(m.industry)) && continue
        push!(get!(groups, m.industry, StockMetrics[]), m)
    end

    # Map nifty closes by date for aligned theme RS_STS% calculation
    nifty_map = Dict{Date, Float64}()
    if !isnothing(nifty)
        nc = filter_valid(nifty)
        for i in eachindex(nc.dates)
            nc.close[i] > 0.0 && (nifty_map[nc.dates[i]] = nc.close[i])
        end
    end

    raw = ThemeRank[]
    for (ind, rows) in groups
        n = length(rows)
        pct50 = round(count(r -> r.above_50dma, rows) / n * 100.0; digits = 1)
        pct20 = round(count(r -> r.above_20dma, rows) / n * 100.0; digits = 1)
        r1 = [r.ret_1m_pct for r in rows if !isnothing(r.ret_1m_pct)]
        r3 = [r.ret_3m_pct for r in rows if !isnothing(r.ret_3m_pct)]
        m1 = isempty(r1) ? nothing : round(median(r1); digits = 2)
        m3 = isempty(r3) ? nothing : round(median(r3); digits = 2)

        # Average RS_STS% and RS Thrust across stocks with aligned Nifty history (cap sample to 20 largest for speed)
        sts_vals = Float64[]
        thr_vals = Float64[]
        if !isnothing(nifty) && !isempty(nifty_map)
            sorted_rows = sort(rows; by = r -> -(isnothing(r.avg_to_cr) ? 0.0 : r.avg_to_cr))
            for r in sorted_rows[1:min(20, length(sorted_rows))]
                s, t = rs_rankings(r.history, nifty)
                !isnothing(s) && push!(sts_vals, s)
                !isnothing(t) && push!(thr_vals, t)
            end
        end
        rs_sts = isempty(sts_vals) ? nothing : round(mean(sts_vals); digits = 4)
        rs_thr = isempty(thr_vals) ? nothing : round(mean(thr_vals); digits = 4)
        push!(raw, ThemeRank(0, ind, n, pct50, pct20, m1, m3, rs_sts, rs_thr))
    end

    sort!(raw; by = x -> (
        -(isnothing(x.rs_sts_pct) ? -1.0 : x.rs_sts_pct),
        -x.pct_gt_50dma,
        -(isnothing(x.med_1m_ret) ? -1e9 : x.med_1m_ret),
        x.industry,
    ))
    return [ThemeRank(i, x.industry, x.stocks, x.pct_gt_50dma, x.pct_gt_20dma, x.med_1m_ret, x.med_3m_ret, x.rs_sts_pct, x.rs_thrust) for (i, x) in enumerate(raw)]
end

"""
    build_confluence_report(metrics, nifty, suite, cfg; earnings_map = Dict(), focus_cap = 5, min_theme_stocks = 5) -> ConfluenceReport

Build Jeff Sun's complete deterministic list architecture:
- (a) Confluence-ranked `Scan Candidates` (Screen Hit Count + Theme RS Rank)
- (b) 4-bucket watchlist feeds: `Focus <=5`, `Stalking`, `Episodic Pivots`, `Top 5 Themes` (`>= min_theme_stocks` & `JS-HEALTH-EXCL` filtered!)
- (c) Anti-chase flags: `4+ up-days`, `20-DMA rejection`, upcoming earnings within 5 days, and `JS-CHASE-01` missed pivot (`Days Since Pivot > 0`)
"""
function build_confluence_report(
    metrics::AbstractVector{StockMetrics},
    nifty::Union{OHLCVSeries, Nothing},
    suite::ScreenerSuiteReport,
    cfg::TrackerConfig;
    earnings_map::Dict{String, Date} = Dict{String, Date}(),
    focus_cap::Int = 5,
    min_theme_stocks::Int = 5,
    today::Union{Date, Nothing} = nothing,
)::ConfluenceReport
    themes = compute_theme_rankings(metrics, nifty)
    theme_rank_map = Dict(t.industry => t.rank for t in themes)
    n_themes = max(1, length(themes))
    # Enforce >= min_theme_stocks cluster size AND JS-HEALTH-EXCL (exclude Healthcare/Pharma/Biotech + Unclassified)
    eligible_themes = [
        t for t in themes if
        t.stocks >= min_theme_stocks &&
        lowercase(strip(t.industry)) != "unclassified" &&
        !is_health_pharma_excluded("", t.industry, cfg.evening.exclude_industries)
    ]
    top_themes = eligible_themes[1:min(5, length(eligible_themes))]

    # Map every symbol -> list of screeners hit across the entire suite
    hit_map = Dict{String, Vector{String}}()
    named_groups = (
        ("Stage2", suite.stage2_trend),
        ("MACoil", suite.ma_contraction),
        ("VCP", suite.vcp_tightness),
        ("PocketPivot", suite.pocket_pivots),
        ("HighADR", suite.high_adr_momentum),
        ("IPO", suite.ipo_base),
        ("LiquidETF", suite.liquid_etfs),
        ("MegaCap", suite.megacap_liquid),
        ("GapUpEP", suite.gap_up_continuation),
        ("Reversal", suite.reversal_setups),
        ("ResilienceRS", suite.resilience_rs),
        ("MeanRevPB", suite.mean_reversion_pullback),
        ("IntradayRev", suite.focus_intraday_reversal),
        ("HighADR_InsideDay", suite.high_adr_inside_day),
        ("PEG_Delayed", suite.peg_delayed_reaction),
    )
    for (tag, grp) in named_groups, h in grp
        lst = get!(hit_map, h.symbol, String[])
        tag in lst || push!(lst, tag)
    end

    nifty_ret_1m = 0.0
    if !isnothing(nifty)
        nc = filter_valid(nifty)
        if length(nc) >= 22 && nc.close[end - 21] > 0.0
            nifty_ret_1m = (nc.close[end] / nc.close[end - 21] - 1.0) * 100.0
        end
    end

    eq_rule = dispatch_rule(cfg, "Equity")
    raw_cands = ConfluenceCandidate[]
    as_of = isempty(metrics) ? nothing : maximum(m.date for m in metrics)
    ref_day = !isnothing(today) ? today : as_of

    for m in metrics
        is_health_pharma_excluded(m.symbol, m.industry, cfg.evening.exclude_industries) && continue
        hits = get(hit_map, m.symbol, String[])
        isempty(hits) && continue
        hit_count = length(hits)
        t_rank = get(theme_rank_map, m.industry, n_themes)
        rv50 = rvol_ratio(m.history; lookback = cfg.rules.rvol_lookback)
        rs1m = isnothing(m.ret_1m_pct) ? nothing : round(m.ret_1m_pct - nifty_ret_1m; digits = 2)
        vs = !isnothing(nifty) ? vars_score(m.history, nifty) : nothing
        lin = price_linearity_score(m.history)
        pp = "PocketPivot" in hits
        ac = compute_anti_chase_flags(m.history; today = ref_day, earnings_date = get(earnings_map, m.symbol, nothing))

        # Deterministic Confluence Score:
        #   Screen Hit Count (dominant) + Theme Leadership + VARS/RS + Linearity - Anti-Chase Penalty
        theme_bonus = max(0.0, (1.0 - (t_rank - 1) / n_themes)) * 25.0
        rs_bonus = isnothing(vs) ? 0.0 : clamp(vs * 8.0, -10.0, 20.0)
        lin_bonus = isnothing(lin.score) ? 0.0 : lin.score * 15.0
        ac_penalty = (ac.up_days_4plus ? 20.0 : 0.0) +
                     (ac.dma20_rejection ? 25.0 : 0.0) +
                     (ac.earnings_within_5d ? 40.0 : 0.0) +
                     (ac.missed_pivot ? 30.0 : 0.0)
        score = round(hit_count * 25.0 + theme_bonus + rs_bonus + lin_bonus - ac_penalty; digits = 2)

        is_ep = ("GapUpEP" in hits) || ("IntradayRev" in hits) || (pp && !isnothing(rv50) && rv50 >= 1.5)
        ext_ok = !isnothing(m.ext_50ma_atr) && 0.0 <= m.ext_50ma_atr <= eq_rule.max_ext_50ma_atr
        is_stalk = ("VCP" in hits) || ("MACoil" in hits) || ("MeanRevPB" in hits) || ("Stage2" in hits)
        bucket = if is_ep && !ac.earnings_within_5d
            "EPISODIC_PIVOT"
        elseif m.stage2 && ext_ok && !ac.has_any_flag && hit_count >= 2 && (lin.score === nothing || lin.score >= 0.45)
            "FOCUS"
        elseif is_stalk
            "STALKING"
        else
            "CANDIDATE"
        end
        detail = "Hits=$(join(hits, "+")) | Theme=#$(t_rank)" * (ac.has_any_flag ? " | WARN:$(ac.label)" : "")
        push!(
            raw_cands,
            ConfluenceCandidate(
                0, m.symbol, m.industry, round(m.close; digits = 2),
                m.adr20_pct === nothing ? nothing : round(m.adr20_pct; digits = 2),
                m.atr14 === nothing ? nothing : round(m.atr14; digits = 2),
                m.ext_50ma_atr === nothing ? nothing : round(m.ext_50ma_atr; digits = 2),
                m.avg_to_cr === nothing ? nothing : round(m.avg_to_cr; digits = 1),
                rv50 === nothing ? nothing : round(rv50; digits = 2),
                rs1m,
                vs === nothing ? nothing : round(vs; digits = 2),
                lin.score,
                pp,
                hits,
                hit_count,
                t_rank,
                score,
                ac,
                bucket,
                detail,
            ),
        )
    end

    sort!(raw_cands; by = c -> (-c.screen_hit_count, c.theme_rs_rank, -c.confluence_score, c.symbol))
    ranked = [
        ConfluenceCandidate(
            i, c.symbol, c.industry, c.close, c.adr20_pct, c.atr14, c.ext_50ma_atr, c.avg_to_cr,
            c.rvol50, c.rs_1m_vs_nifty, c.vars, c.linearity, c.pocket_pivot, c.screen_hits,
            c.screen_hit_count, c.theme_rs_rank, c.confluence_score, c.anti_chase, c.bucket, c.detail,
        )
        for (i, c) in enumerate(raw_cands)
    ]

    # Exact 4-bucket watchlist feeds: Focus capped strictly at <= 5
    focus_pool = sort([c for c in ranked if c.bucket == "FOCUS"]; by = c -> (-c.confluence_score, c.theme_rs_rank, c.symbol))
    focus = focus_pool[1:min(focus_cap, length(focus_pool))]
    focus_syms = Set(c.symbol for c in focus)

    # Overflow FOCUS candidates roll cleanly into STALKING so no good setup is dropped
    stalking = sort(
        [c for c in ranked if c.bucket == "STALKING" || (c.bucket == "FOCUS" && !(c.symbol in focus_syms))];
        by = c -> (-c.confluence_score, c.theme_rs_rank, c.symbol),
    )
    ep = sort([c for c in ranked if c.bucket == "EPISODIC_PIVOT"]; by = c -> (-c.confluence_score, -(c.rvol50 === nothing ? 0.0 : c.rvol50), c.symbol))

    return ConfluenceReport(as_of, length(metrics), ranked, focus, stalking, ep, top_themes, themes)
end

# ---------------------------------------------------------------------------
# Dual Live Windows: 09:45 IST (entry) & 15:05 IST (closing exit check)
# ---------------------------------------------------------------------------

"""
    classify_live_window(dt_ist) -> String

Classify an IST timestamp into the exact operational execution window:
- `PRE_OPEN` (`< 09:15`)
- `OPENING_RANGE` (`09:15–09:44`)
- `09:45_ENTRY` (`09:45–10:30` — M30 ORH / LoD% cap / RVOL)
- `INTRADAY` (`10:31–15:04`)
- `15:05_EXIT` (`15:05–15:30` — Day-0 50% cut, Day-3 1/3 trim + BE, 10/20-DMA close breach)
- `AFTER_HOURS` (`> 15:30`)
"""
function classify_live_window(dt_ist::DateTime)::String
    t = Time(dt_ist)
    t < Time(9, 15) && return "PRE_OPEN"
    t < Time(9, 45) && return "OPENING_RANGE"
    t <= Time(10, 30) && return "09:45_ENTRY"
    t < Time(15, 5) && return "INTRADAY"
    t <= Time(15, 30) && return "15:05_EXIT"
    return "AFTER_HOURS"
end

struct ClosingWindowCue
    symbol::String
    days_held::Int
    action::String
    reason::String
    ltp::Union{Float64, Nothing}
    sma10::Union{Float64, Nothing}
    sma20::Union{Float64, Nothing}
    breached_10dma::Bool
    breached_20dma::Bool
end

"""
    evaluate_1505_exit_window(entry, lq, today, holidays, cfg; sma20 = nothing) -> ClosingWindowCue

Evaluate Jeff Sun's **15:05 IST** closing-window position checks:
- **10-DMA closing breach** -> move stop to BE pre-market / exit alert
- **20-DMA closing breach** -> structural trend breakdown exit/reduce alert
- **Day-0 below entry** -> cut 50% into close (protect mental & overnight capital)
- **Day-3 (`T+3`)** -> trim 1/3 + move remaining stop to breakeven
"""
function evaluate_1505_exit_window(
    entry::JournalEntry,
    lq::Union{LiveQuote, Nothing},
    today::Date,
    holidays::AbstractVector{Date},
    cfg::TrackerConfig;
    sma20::Union{Real, Nothing} = nothing,
)::ClosingWindowCue
    days = trading_days_held(entry.entry_date, today, holidays)
    ltp = lq === nothing ? nothing : lq.ltp
    s10 = lq === nothing ? nothing : lq.sma10
    s20 = sma20 === nothing ? nothing : Float64(sma20)
    b10 = ltp !== nothing && s10 !== nothing && ltp < s10
    b20 = ltp !== nothing && s20 !== nothing && ltp < s20

    action, reason = if b20
        ("15:05 EXIT — 20-DMA BREACH", "Price below 20-DMA into close — exit/reduce immediately on Zerodha Kite")
    elseif b10
        ("15:05 ALERT — 10-DMA BREACH", "Price closing below 10-DMA — move stop to BE (₹$(round(entry.entry_price; digits=2))) & trail ORL")
    elseif days <= 0 && ltp !== nothing && ltp < entry.entry_price
        ("15:05 CUT 50% — DAY-0 BELOW ENTRY", "Closing below entry (₹$(round(entry.entry_price; digits=2))) on Day-0 — cut 50% to limit overnight risk")
    elseif days == 3
        ("15:05 T+3 — TRIM 1/3 + STOP TO BE", "Day-3 check — trim 1/3 (especially if flat <+$(cfg.rules.stall_max_r)R) & move remaining stop to BE")
    elseif days <= 0
        ("15:05 HOLD DAY-0", "Above entry — maintain 3-stop ladder (S1/S2/S3)")
    else
        ("15:05 HOLD / TRAIL 10-DMA", "No 10/20-DMA closing breach — keep trailing 10-DMA & ATR% scale-out ladder")
    end

    return ClosingWindowCue(entry.symbol, days, action, reason, ltp, s10, s20, b10, b20)
end

struct SectorExtensionAlert
    industry::String
    stocks::Int
    median_ext_50ma_atr::Float64
    pct_above_warn::Float64
    extended_caution::Bool
    note::String
end

"""
    compute_sector_extension_alerts(metrics, cfg; warn_atr = 5.0, min_stocks = 5)

Evaluate sector/theme 50-DMA ATR extension clusters (Ch. 16 FAQ: *"XLK approaching >5x ATR"*),
flagging `>= min_stocks` non-excluded groups whose median constituent extension exceeds `warn_atr`.
"""
function compute_sector_extension_alerts(
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    warn_atr::Float64 = 5.0,
    min_stocks::Int = 5,
)::Vector{SectorExtensionAlert}
    groups = Dict{String, Vector{Float64}}()
    for m in metrics
        ind = strip(m.industry)
        (isempty(ind) || lowercase(ind) == "unclassified") && continue
        is_health_pharma_excluded(m.symbol, ind, cfg.evening.exclude_industries) && continue
        m.ext_50ma_atr === nothing && continue
        isfinite(m.ext_50ma_atr) || continue
        push!(get!(groups, String(ind), Float64[]), m.ext_50ma_atr)
    end
    alerts = SectorExtensionAlert[]
    for (ind, exts) in groups
        length(exts) >= min_stocks || continue
        med_ext = round(median(exts); digits = 2)
        pct_hi = round(count(>(warn_atr), exts) / length(exts) * 100.0; digits = 1)
        caution = med_ext > warn_atr
        note = caution ? "CAUTION: median $(med_ext)x > $(warn_atr)x ATR" : "OK ($(med_ext)x ATR)"
        push!(alerts, SectorExtensionAlert(ind, length(exts), med_ext, pct_hi, caution, note))
    end
    return sort!(alerts; by = a -> (-a.median_ext_50ma_atr, -a.stocks, a.industry))
end
