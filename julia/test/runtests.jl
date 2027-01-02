using Aqua
using Dates
using HTTP
using JeffSunNSE
using JET
using Test

const CFG = load_config()
const BASE_DAY = Date(2026, 12, 30) # Wednesday

function make_series(
    closes::Vector{Float64};
    spread_pct::Float64 = 0.02,
    vol::Float64 = 500_000.0,
    start_date::Date = Date(2025, 1, 1),
)::OHLCVSeries
    dates = Date[]
    d = start_date
    while length(dates) < length(closes)
        dayofweek(d) < 6 && push!(dates, d)
        d += Day(1)
    end
    opn = [c * 0.998 for c in closes]
    hi = [c * (1.0 + spread_pct / 2) for c in closes]
    lo = [c * (1.0 - spread_pct / 2) for c in closes]
    vols = fill(vol, length(closes))
    return OHLCVSeries(dates, opn, hi, lo, closes, vols)
end

function make_stage2_series(n::Int = 280; start_px::Float64 = 100.0, step_pct::Float64 = 0.0025, spread_pct::Float64 = 0.04, vol::Float64 = 1_500_000.0)::OHLCVSeries
    closes = Float64[]
    px = start_px
    for i in 1:n
        px *= (1.0 + step_pct + 0.001 * sin(i * 0.4))
        push!(closes, px)
    end
    return make_series(closes; spread_pct = spread_pct, vol = vol)
end

function base_quote(;
    symbol::String = "TESTCO",
    category::String = "Equity",
    tier::String = "FOCUS READY",
    ltp::Float64 = 101.0,
    atr14::Float64 = 5.0,
    day_high::Float64 = 101.5,
    day_low::Float64 = 99.0,
    pvol::Float64 = 2.0,
    m30_ok::Bool = true,
    m30_orh::Float64 = 101.0,
    sma10::Float64 = 98.0,
    sma50::Float64 = 95.0,
    prev_close::Float64 = 99.5,
    ext_50::Float64 = 1.2,
)::LiveQuote
    m30 = m30_ok ? M30Result(ok = true, orh = m30_orh, orl = day_low, close = ltp, volume = 200_000.0) : M30Result(error = "missing")
    return LiveQuote(
        symbol, category, tier, true, ext_50, 4.0, 7.0, -2.0,
        ltp, 35.0, sma10, sma50, 80.0, prev_close,
        true, true, true, atr14, 1.75,
        day_high, day_low, 800_000.0, 400_000.0, pvol, m30,
    )
end

function base_context(;
    now_ist::DateTime = DateTime(BASE_DAY, Time(9, 55)),
    entries_today::Int = 0,
    death_cross::String = "CLEAR",
    nifty_ext::Union{Float64, Nothing} = 1.5,
    macro_block::Bool = false,
    one_r::Float64 = 192.5,
    max_pos_inr::Float64 = 13_750.0,
)::QueueContext
    return QueueContext(
        today = Date(now_ist),
        now_ist = now_ist,
        holidays = CFG.holidays,
        one_r = one_r,
        max_pos_inr = max_pos_inr,
        death_cross = death_cross,
        nifty_ext = nifty_ext,
        entries_today = entries_today,
        macro_block = macro_block,
    )
end

@testset "JeffSunNSE.jl — 38 Jeff Sun Guide Rules + Engine Tests" begin
    @testset "Config & Universe (Jeff Original Guide Default + Legacy v4.0.0)" begin
        @test CFG.rules.lod_cap_atr == 0.60
        @test CFG.rules.lod_cap_atr_strict == 0.50
        @test CFG.rules.rvol_lookback == 50 # JS-RVOL-PROP
        @test CFG.rules.max_new_entries_per_session == 3
        @test CFG.rules.max_single_pos_pct == 0.25
        @test CFG.rules.nifty_extension_pause_atr == 6.0 # JS-INDEX-PROP
        @test dispatch_rule(CFG, "Equity").max_ext_50ma_atr == 4.0 # JS-EXT-PROP
        @test "Healthcare" in CFG.evening.exclude_industries # JS-BIO-PROP JS-BINARY-01
        uni = load_universe()
        @test length(uni) >= 450
        @test dispatch_rule(CFG, "ETF").require_rvol == false
        @test dispatch_rule(CFG, "Equity").require_rvol == true

        legacy = load_config(LEGACY_CONFIG_PATH)
        @test legacy.rules.nifty_extension_pause_atr == 4.0
        @test legacy.rules.rvol_lookback == 20
        @test dispatch_rule(legacy, "Equity").max_ext_50ma_atr == 3.5
        @test isempty(legacy.evening.exclude_industries)
    end

    @testset "Calendar & Session (JS-SESSION-01, JS-HOLIDAY-01)" begin
        # JS-SESSION-01
        s_open, s_close = session_bounds(CFG, BASE_DAY)
        @test Time(s_open) == Time(9, 15)
        @test Time(s_close) == Time(15, 30)
        @test in_trading_hours(CFG, CFG.holidays, DateTime(BASE_DAY, Time(9, 15)))
        @test in_trading_hours(CFG, CFG.holidays, DateTime(BASE_DAY, Time(15, 30)))
        @test !in_trading_hours(CFG, CFG.holidays, DateTime(BASE_DAY, Time(9, 14)))
        @test !in_trading_hours(CFG, CFG.holidays, DateTime(BASE_DAY, Time(15, 31)))
        @test minutes_since_open(CFG, DateTime(BASE_DAY, Time(9, 45))) ≈ 30.0

        # JS-HOLIDAY-01
        @test is_weekend(Date(2026, 12, 26))
        @test !is_trading_day(Date(2026, 12, 26), CFG.holidays)
        @test is_holiday(Date(2027, 1, 26), CFG.holidays)
        @test !is_trading_day(Date(2027, 1, 26), CFG.holidays)
        @test is_trading_day(BASE_DAY, CFG.holidays)
        skipped = build_live_payload(
            CFG,
            ["ENGINERSIN"];
            daily_fetcher = _ -> error("should not fetch"),
            intraday_fetcher = _ -> error("should not fetch"),
            m30_fetcher = _ -> error("should not fetch"),
            current_ist = DateTime(Date(2027, 1, 26), Time(10, 0)),
        )
        @test skipped.status == "SKIPPED"
    end

    @testset "Charges (Zerodha CNC)" begin
        ch = cnc_charges(10_000.0, 12_000.0, CFG)
        @test ch > 30.0
        @test net_pnl(10_000.0, 12_000.0, CFG) ≈ 2_000.0 - ch
    end

    @testset "Indicators & Screens (JS-RVOL-02, JS-STAGE-01, JS-RS-01, JS-STREAK-01, JS-SCREENFLAG-01)" begin
        # JS-RVOL-02
        pvol = projected_volume(100_000.0, 200_000.0, 30.0, CFG)
        @test pvol ≈ 0.5 * (375.0 / 30.0) * 0.5
        pvol_floor = projected_volume(100_000.0, 200_000.0, 5.0, CFG)
        @test pvol_floor ≈ 0.5 * (375.0 / 15.0) * 0.5
        @test projected_volume(100_000.0, 200_000.0, 400.0, CFG) ≈ 0.5

        # JS-STAGE-01
        rising = make_stage2_series(260; step_pct = 0.002)
        m_rise = compute_metrics("RISE", "Capital Goods", rising)
        @test m_rise.stage2 == true
        @test m_rise.sma50 > m_rise.sma200
        @test m_rise.sma200 > m_rise.sma200_20

        falling = make_stage2_series(260; start_px = 500.0, step_pct = -0.002)
        m_fall = compute_metrics("FALL", "Capital Goods", falling)
        @test m_fall.stage2 == false

        # JS-RS-01
        nifty = make_stage2_series(120; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        leader = make_stage2_series(120; start_px = 100.0, step_pct = 0.004, spread_pct = 0.03, vol = 1_000_000.0)
        sts, thrust = rs_rankings(leader, nifty)
        @test sts !== nothing && 0.0 <= sts <= 1.0
        @test sts > 0.8
        @test thrust !== nothing

        # JS-STREAK-01
        @test nifty_up_streak([100.0, 99.0, 100.0, 101.0, 102.0, 103.0]) == 4
        @test nifty_up_streak([100.0, 102.0, 101.0]) == 0

        # JS-SCREENFLAG-01
        dates = [Date(2026, 1, 1) + Day(i) for i in 0:139]
        opn = fill(100.0, 140)
        hi = fill(104.0, 140)
        lo = fill(99.5, 140)
        cl = fill(100.0, 140)
        vol = fill(600_000.0, 140)
        # Create steady uptrend to pass 52W low + 50% and 6M + 60% checks
        for i in 1:140
            base = 60.0 + i * 0.6
            opn[i] = base
            cl[i] = base + 0.1
            hi[i] = base * 1.038
            lo[i] = base
        end
        # Last two candles: red mother candle followed by green harami inside candle
        opn[139] = 152.0; hi[139] = 153.0; lo[139] = 140.0; cl[139] = 141.0
        opn[140] = 143.0; hi[140] = 148.0; lo[140] = 142.0; cl[140] = 146.0
        sc = compute_screens(OHLCVSeries(dates, opn, hi, lo, cl, vol))
        @test occursin("Bullish Harami", sc.r85)
        @test sc.r95 == "YES"
    end

    @testset "Execution Queue Gates (JS-LOD-01/02, JS-ENTRY-01/02/03, JS-STOP-01, JS-SIZE-01, JS-RVOL-01/03, JS-GAP-01, JS-MACRO-01, JS-EARN-01, JS-CHART-01, JS-EXIT-01, JS-REGIME-01, JS-DEATH-01)" begin
        focus = FocusItem("TESTCO"; industry = "Capital Goods", earnings_checked = BASE_DAY)

        # JS-LOD-01 & JS-ENTRY-01
        bars_ok = IntradaySeries(
            [DateTime(BASE_DAY, Time(9, 15)), DateTime(BASE_DAY, Time(9, 45))],
            [100.0, 101.2],
            [101.5, 102.0],
            [99.0, 100.5],
            [101.0, 101.8],
            [200_000.0, 150_000.0],
        )
        m30 = m30_orh(bars_ok, BASE_DAY)
        @test m30.ok == true
        @test m30.orh == 101.5
        @test m30.orl == 99.0
        bars_unconfirmed = IntradaySeries([DateTime(BASE_DAY, Time(9, 15))], [100.0], [101.5], [99.0], [101.0], [200_000.0])
        @test m30_orh(bars_unconfirmed, BASE_DAY).ok == false

        q = base_quote(m30_orh = 101.0, day_low = 99.0, atr14 = 5.0)
        row_go = build_queue_row("TESTCO", q, focus, CFG, base_context())
        @test row_go.verdict == "GO — KITE CNC"
        @test row_go.lod == 99.0 # JS-LOD-01

        # JS-STOP-01: 3-stop ladder S1/S2/S3(LoD) rounded to NSE 6-tier tick (p < 250 -> 0.01)
        @test row_go.s1 == 100.33
        @test row_go.s2 == 99.67
        @test row_go.lod == 99.0
        @test row_go.trigger == 101.0
        @test row_go.gtt_cap == 101.51

        # JS-EXIT-01: T1 = entry + 2R
        @test row_go.t1 ≈ 101.0 + 4.0

        # JS-SIZE-01: min(floor(1R / risk), floor(25% cap / trigger))
        @test row_go.qty == min(floor(Int, 192.5 / 2.0), floor(Int, 13_750.0 / 101.0))
        row_cap = build_queue_row("TESTCO", q, focus, CFG, base_context(one_r = 50_000.0, max_pos_inr = 1_000.0))
        @test row_cap.qty == floor(Int, 1_000.0 / 101.0)

        # JS-ENTRY-02: wait before 09:45 IST
        row_early = build_queue_row("TESTCO", q, focus, CFG, base_context(now_ist = DateTime(BASE_DAY, Time(9, 30))))
        @test row_early.verdict == "WAIT — BEFORE 09:45"

        # JS-LOD-02: abort above 60% ATR
        q_wide = base_quote(m30_orh = 103.5, day_low = 99.0, atr14 = 5.0) # 90% ATR
        @test startswith(build_queue_row("TESTCO", q_wide, focus, CFG, base_context()).verdict, "ABORT (>60%)")

        # JS-ENTRY-03: max 3 entries per session
        row_4th = build_queue_row("TESTCO", q, focus, CFG, base_context(entries_today = 3))
        @test row_4th.verdict == "3/3 — NO NEW ENTRIES"

        # JS-RVOL-01 & JS-RVOL-03
        q_low_rvol = base_quote(category = "Equity", pvol = 1.1)
        @test build_queue_row("TESTCO", q_low_rvol, focus, CFG, base_context()).verdict == "WAIT RVOL"
        q_etf = base_quote(symbol = "NIFTYBEES", category = "ETF", pvol = 0.4)
        @test build_queue_row("NIFTYBEES", q_etf, nothing, CFG, base_context()).verdict == "GO — KITE CNC"

        # JS-GAP-01
        focus_gap = FocusItem("TESTCO"; earnings_checked = BASE_DAY, gap_resistance = "Y")
        @test build_queue_row("TESTCO", q, focus_gap, CFG, base_context()).verdict == "NO GO — GAP RESISTANCE"

        # JS-MACRO-01
        @test macro_blocks([MacroEvent(BASE_DAY, "RBI Policy", "IN")], BASE_DAY, CFG.holidays) == true
        @test macro_blocks([MacroEvent(BASE_DAY + Day(1), "CPI", "IN")], BASE_DAY, CFG.holidays) == true
        @test macro_blocks([MacroEvent(BASE_DAY + Day(10), "CPI", "IN")], BASE_DAY, CFG.holidays) == false
        @test build_queue_row("TESTCO", q, focus, CFG, base_context(macro_block = true)).verdict == "NO NEW — MACRO EVENT"

        # JS-EARN-01
        focus_stale = FocusItem("TESTCO"; earnings = "None in 10d", earnings_checked = BASE_DAY - Day(14))
        ok_s, reason_s = earnings_ok(focus_stale, BASE_DAY, CFG.holidays)
        @test ok_s == false && reason_s == "BLOCK — EARNINGS DATE"
        ok_f, _ = earnings_ok(focus, BASE_DAY, CFG.holidays)
        @test ok_f == true

        # JS-CHART-01
        focus_b = FocusItem("TESTCO"; earnings_checked = BASE_DAY, chart_gate = "B-Rated")
        @test build_queue_row("TESTCO", q, focus_b, CFG, base_context()).verdict == "SKIP — CHART GATE"

        # JS-REGIME-01
        @test build_queue_row("TESTCO", q, focus, CFG, base_context(nifty_ext = 6.5)).verdict == "PAUSE NEW RISK (NIFTY >6x ATR)"
        @test build_queue_row("TESTCO", q, focus, CFG, base_context(nifty_ext = 4.5)).verdict == "GO — KITE CNC"
        legacy_cfg = load_config(LEGACY_CONFIG_PATH)
        @test build_queue_row("TESTCO", q, focus, legacy_cfg, base_context(nifty_ext = 4.5)).verdict == "PAUSE NEW RISK (NIFTY >4x ATR)"

        # JS-DEATH-01
        @test death_cross_status(21_000.0, 21_500.0, "YES") == "STAND ASIDE — DEATH CROSS"
        @test death_cross_status(21_000.0, 21_500.0, "NO") == "CLEAR"
        @test build_queue_row("TESTCO", q, focus, CFG, base_context(death_cross = "STAND ASIDE — DEATH CROSS")).verdict == "HOLD — DEATH CROSS"
    end

    @testset "Live Tiers & Gap Caution (JS-AUTO-01, JS-GAP-02)" begin
        # JS-AUTO-01
        s_auto = make_stage2_series(260; step_pct = 0.002)
        m0 = compute_metrics("HOT", "IT", s_auto)
        m_ext = StockMetrics(
            m0.symbol, m0.industry, m0.date, m0.close, 4.0, 5.0, 6.0, 50.0,
            m0.rvol20, m0.ret_1m_pct, m0.ret_3m_pct, m0.off_52w_high_pct,
            m0.above_20dma, m0.above_50dma, m0.above_200dma, m0.is_52w_nh, m0.is_52w_nl,
            true, m0.sma10, m0.sma20, m0.sma50, m0.sma200, m0.sma200_20,
            m0.avg_vol20, m0.avg_rupee_vol20, m0.high_52w, m0.low_52w, m0.history,
        )
        @test scanner_tier(m_ext, "Equity", CFG) == "AUTO-PASS"

        # JS-GAP-02
        gc = nifty_gap_caution(22_000.0, 22_400.0, CFG)
        @test gc.caution == true
        @test gc.blocks_go == false
    end

    @testset "Journal Exit Cues & Industry Guard (JS-EXIT-02/03/04/05, JS-STALL-01, JS-INDUSTRY-01)" begin
        q_ok = base_quote(ltp = 104.0, sma10 = 98.0, prev_close = 100.0, sma50 = 90.0, atr14 = 5.0)

        # JS-EXIT-05: T+1/T+2 trim 1/3 at +2R
        e1 = JournalEntry(entry_date = BASE_DAY - Day(1), symbol = "TESTCO", entry_price = 100.0, stop_price = 96.0, qty = 30)
        c1 = cue_for_entry(e1, q_ok, BASE_DAY, CFG.holidays, CFG)
        @test c1.cue == "T+1/T+2: trim 1/3 at +2R"

        # JS-EXIT-04: T3 = 50-DMA + 8 ATR
        @test c1.t3_target ≈ 90.0 + 8.0 * 5.0

        # JS-EXIT-02: T+3 cue
        e3 = JournalEntry(entry_date = Date(2026, 12, 25), symbol = "TESTCO", entry_price = 100.0, stop_price = 96.0, qty = 30)
        c3 = cue_for_entry(e3, base_quote(ltp = 101.0, sma10 = 98.0, prev_close = 100.0), BASE_DAY, CFG.holidays, CFG)
        @test c3.days_held == 3
        @test c3.cue == "T+3: cut 1/3 if flat; move stop to BE"

        # JS-STALL-01: held >= 3 days and gain < +0.5R
        @test c3.stall_cue == "Consider early trim — stalled"

        # JS-EXIT-03: 10-DMA breach
        q_breach = base_quote(ltp = 96.0, sma10 = 99.0, prev_close = 97.5)
        c_breach = cue_for_entry(e3, q_breach, BASE_DAY, CFG.holidays, CFG)
        @test c_breach.cue == "EXIT — <10-DMA BREACH!"

        # JS-INDUSTRY-01: warning at 2+ same-industry names
        f_list = [FocusItem("AAA"; industry = "Capital Goods"), FocusItem("BBB"; industry = "IT")]
        o_list = [JournalEntry(entry_date = BASE_DAY, symbol = "CCC", entry_price = 100.0, stop_price = 95.0, qty = 10, industry = "Capital Goods")]
        warns = industry_guard_warnings(f_list, o_list)
        @test haskey(warns, "Capital Goods")
        @test sort(warns["Capital Goods"]) == ["AAA", "CCC"]
        @test !haskey(warns, "IT")
    end

    @testset "Evening Scan (JS-SCREEN-01/02/03/04, JS-BREADTH-01, JS-EQ-01)" begin
        nifty = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        ew = make_stage2_series(260; start_px = 110.0, step_pct = 0.0006, spread_pct = 0.01, vol = 50_000.0)
        nb = make_stage2_series(260; start_px = 220.0, step_pct = 0.0005, spread_pct = 0.01, vol = 200_000.0)

        m_fast = compute_metrics("FAST", "Capital Goods", make_stage2_series(260; start_px = 100.0, step_pct = 0.0026, spread_pct = 0.04, vol = 2_000_000.0))
        m_slow = compute_metrics("SLOW", "Capital Goods", make_stage2_series(260; start_px = 100.0, step_pct = 0.0018, spread_pct = 0.04, vol = 2_000_000.0))
        m_low_adr = compute_metrics("CALM", "IT", make_stage2_series(260; start_px = 100.0, step_pct = 0.0018, spread_pct = 0.01, vol = 2_000_000.0))
        m_low_liq = compute_metrics("THIN", "IT", make_stage2_series(260; start_px = 100.0, step_pct = 0.0018, spread_pct = 0.04, vol = 5_000.0))
        m_ext = StockMetrics(
            "OVER", "IT", m_slow.date, m_slow.close, 4.0, 5.0, 4.8, 40.0,
            m_slow.rvol20, 15.0, 20.0, -1.0, true, true, true, true, false, true,
            m_slow.sma10, m_slow.sma20, m_slow.sma50, m_slow.sma200, m_slow.sma200_20,
            m_slow.avg_vol20, m_slow.avg_rupee_vol20, m_slow.high_52w, m_slow.low_52w, m_slow.history,
        )

        benches = Dict(CFG.benchmarks.nifty => nifty, CFG.benchmarks.equal_weight => ew, CFG.benchmarks.niftybees => nb)
        ev = analyse_evening([m_fast, m_slow, m_low_adr, m_low_liq, m_ext], benches, CFG)
        syms = [c.symbol for c in ev.candidates]
        @test "FAST" in syms
        @test "SLOW" in syms
        @test !("CALM" in syms) # JS-SCREEN-01
        @test !("THIN" in syms) # JS-SCREEN-02
        @test !("OVER" in syms) # JS-SCREEN-03
        @test syms[1] == "FAST" # JS-SCREEN-04
        @test ev.pct20 >= 0.0 && ev.nh_52w >= 0 && ev.nl_52w >= 0 # JS-BREADTH-01
        @test ev.ew_ratio !== nothing && ev.ew_ratio > 0.0 # JS-EQ-01
    end

    @testset "Backtest Long-Only & CSV Privacy (JS-LONG-01)" begin
        nifty = make_stage2_series(280; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        stock = make_stage2_series(280; start_px = 100.0, step_pct = 0.0020, spread_pct = 0.04, vol = 2_000_000.0)
        trades = simulate_symbol("LONGCO", stock, nifty, CFG; start_date = Date(2025, 1, 1))
        @test all(t -> t.side == "LONG" && t.qty >= 1, trades) # JS-LONG-01

        sw = sweep(Dict("LONGCO" => stock), nifty, CFG; start_date = Date(2025, 1, 1))
        @test any(r -> r.live_default, sw)

        mktempdir() do dir
            @test_throws ArgumentError write_safe_csv(joinpath(dir, "bad.csv"), ["Symbol", "Net PnL"], Any[])
            @test_throws ArgumentError write_safe_csv(joinpath(dir, "bad2.csv"), ["Symbol", "Capital"], Any[])
            good = write_compute_status_csv(joinpath(dir, "status.csv"), "evening", "OK", "clean")
            @test isfile(good)
        end
    end

    @testset "Yahoo Normalization" begin
        @test normalize_yahoo_symbol("tcs") == "TCS.NS"
        @test normalize_yahoo_symbol("^NSEI") == "^NSEI"
        @test normalize_yahoo_symbol("INFY.NS") == "INFY.NS"
    end

    @testset "Guide Extras & Proposed-Rule Toggles (Non-Destructive)" begin
        # 50D RVOL & multi-timeframe return helpers
        s_vol = make_stage2_series(140; step_pct = 0.008, spread_pct = 0.04, vol = 1_500_000.0)
        @test rvol50(s_vol) ≈ 1.0
        @test rvol_ratio(s_vol; lookback = 20) ≈ 1.0
        @test return_pct_over(s_vol, 5) > 0.0
        @test return_pct_over(s_vol, 126) > 100.0

        # Strongest Movers weekly screeners (1W>20%, 1M>30%, 3M>50%, 6M>100%)
        m_rocket = compute_metrics("ROCKET", "Capital Goods", make_stage2_series(150; start_px = 50.0, step_pct = 0.04, spread_pct = 0.05, vol = 5_000_000.0))
        m_pharma = compute_metrics("BIOTECH", "Healthcare", make_stage2_series(150; start_px = 50.0, step_pct = 0.04, spread_pct = 0.05, vol = 5_000_000.0))
        rep_default = screen_strongest_movers([m_rocket, m_pharma], CFG)
        @test !isempty(rep_default.movers_1w)
        @test !isempty(rep_default.movers_1m)
        @test !isempty(rep_default.movers_3m)
        @test !isempty(rep_default.movers_6m)
        @test length(rep_default.multi_bucket) == 1
        @test rep_default.multi_bucket[1].symbol == "ROCKET"

        rep_all = screen_strongest_movers([m_rocket, m_pharma], CFG; exclude_industries = String[])
        @test length(rep_all.multi_bucket) == 2

        # Capital-by-ADR% sizing reference table
        tbl = build_sizing_table(CFG)
        @test length(tbl) == 21
        @test all(r -> r.capped_notional_inr <= CFG.rules.capital_inr * CFG.rules.max_single_pos_pct + 1e-6, tbl)
        @test tbl[1].binding_constraint == "CAP (25%)"
        @test tbl[end].binding_constraint == "1R RISK"

        # 2-week gain drawdown guard
        @test check_two_week_drawdown_guard(100.0, 500.0).status == "CLEAR"
        @test check_two_week_drawdown_guard(-260.0, 500.0).status == "CAUTION"
        @test check_two_week_drawdown_guard(-500.0, 500.0).status == "STOP_TRADING_TODAY"
        @test check_two_week_drawdown_guard(-450.0, 0.0; one_r = 192.5).status == "STOP_TRADING_TODAY"

        # JS-EXTDN-01 (test_index_extension_classification): Index extension read (Jeff's 6x original caution vs legacy 4x pause, plus downside extremes)
        legacy_cfg = load_config(LEGACY_CONFIG_PATH)
        @test classify_index_extension(1.5, CFG).zone == "NORMAL"
        @test classify_index_extension(4.5, CFG).zone == "NORMAL"
        @test classify_index_extension(6.5, CFG).zone == "EXTREME_UPSIDE_CAUTION"
        @test classify_index_extension(4.5, legacy_cfg).zone == "PAUSE_NEW_RISK"
        @test classify_index_extension(-4.5, legacy_cfg).zone == "OVERSOLD"
        @test classify_index_extension(-6.5, CFG).zone == "EXTREME_DOWNSIDE"
        @test classify_index_extension(nothing, CFG).zone == "DATA_MISSING"

        # Evening industry exclusion (default excludes Healthcare under Jeff original guide)
        nifty = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        m_a = compute_metrics("CAP1", "Capital Goods", make_stage2_series(260; start_px = 100.0, step_pct = 0.0020, spread_pct = 0.04, vol = 2_000_000.0))
        m_h = compute_metrics("HLTH1", "Healthcare", make_stage2_series(260; start_px = 100.0, step_pct = 0.0022, spread_pct = 0.04, vol = 2_000_000.0))
        ev_default = analyse_evening([m_a, m_h], Dict(CFG.benchmarks.nifty => nifty), CFG)
        @test [c.symbol for c in ev_default.candidates] == ["CAP1"]
        ev_incl = analyse_evening([m_a, m_h], Dict(CFG.benchmarks.nifty => nifty), CFG; exclude_industries = String[])
        @test length(ev_incl.candidates) == 2

        # Proposed-rule comparison helper
        comp = compare_proposed_rules(
            Dict("CAP1" => m_a.history, "HLTH1" => m_h.history),
            nifty,
            CFG;
            industries = Dict("CAP1" => "Capital Goods", "HLTH1" => "Healthcare"),
            start_date = Date(2025, 1, 1),
        )
        @test length(comp) == 6
        @test comp[1].label == "Jeff original (active default)"

        # Post-market routine split (Up Day vs Down Day)
        n_up = make_series([22_000.0, 22_200.0])
        n_dn = make_series([22_200.0, 22_000.0])
        n_fl = make_series([22_000.0, 22_010.0])
        @test build_post_market_routine(n_up, CFG).session_type == "UP_DAY"
        @test build_post_market_routine(n_dn, CFG).session_type == "DOWN_DAY"
        @test build_post_market_routine(n_fl, CFG).session_type == "FLAT_DAY"

        # Jeff Sun Guide tab indicators: ROC, VARS/VARW, Pocket Pivot (R5 / R11 / R49 / R51)
        @test roc_pct(m_a.history; period = 21) ≈ m_a.ret_1m_pct
        s_strong = make_stage2_series(60; start_px = 100.0, step_pct = 0.006, spread_pct = 0.02, vol = 500_000.0)
        s_weak = make_stage2_series(60; start_px = 100.0, step_pct = -0.004, spread_pct = 0.02, vol = 500_000.0)
        s_bench = make_stage2_series(60; start_px = 20_000.0, step_pct = 0.001, spread_pct = 0.015, vol = 0.0)
        @test vars_score(s_strong, s_bench) > 0.0
        @test vars_score(s_weak, s_bench) < 0.0

        pp_dates = [Date(2026, 6, 1) + Day(i) for i in 0:14]
        pp_closes = [100.0, 99.0, 100.0, 98.5, 99.5, 98.0, 99.0, 97.5, 98.5, 98.0, 99.0, 98.5, 99.0, 98.8, 102.0]
        pp_vols = [300.0, 400.0, 350.0, 420.0, 300.0, 410.0, 350.0, 430.0, 300.0, 390.0, 300.0, 380.0, 320.0, 400.0, 900.0]
        pp_s = OHLCVSeries(pp_dates, pp_closes, pp_closes .+ 1.0, pp_closes .- 1.0, pp_closes, pp_vols)
        @test is_pocket_pivot(pp_s; lookback = 10) == true
    end

    @testset "Jeff Sun Screener Suite & Trading Tools" begin
        # MA bundle (10/20/50/100/150/200) and tight flat contraction spread
        flat = make_series(fill(100.0, 260); spread_pct = 0.02, vol = 2_000_000.0)
        mb = ma_bundle(flat)
        @test mb.sma100 ≈ 100.0
        @test mb.sma150 ≈ 100.0
        @test ma_contraction_spread(flat) ≈ 0.0 atol = 1e-9

        # Full 11-screener suite
        nifty = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        m_s2 = compute_metrics("TREND1", "Capital Goods", make_stage2_series(260; start_px = 100.0, step_pct = 0.0022, spread_pct = 0.04, vol = 2_000_000.0))
        m_hi = compute_metrics("ADRHI", "IT", make_stage2_series(260; start_px = 100.0, step_pct = 0.0022, spread_pct = 0.06, vol = 2_000_000.0))
        m_etf = compute_metrics("NIFTYBEES", "ETF", make_stage2_series(260; start_px = 250.0, step_pct = 0.0010, spread_pct = 0.02, vol = 500_000.0))
        m_mega = compute_metrics("MEGA1", "Financial Services", make_stage2_series(260; start_px = 1_500.0, step_pct = 0.0015, spread_pct = 0.025, vol = 5_000_000.0))
        m_ipo = compute_metrics("IPO1", "Consumer Services", make_stage2_series(120; start_px = 300.0, step_pct = 0.0020, spread_pct = 0.04, vol = 1_000_000.0))
        m_bio = compute_metrics("BIO1", "Healthcare", make_stage2_series(260; start_px = 500.0, step_pct = 0.0022, spread_pct = 0.04, vol = 2_000_000.0))

        # Gap-up continuation bar (+6% open gap on 2.5x volume)
        gs = make_stage2_series(80; start_px = 100.0, step_pct = 0.002, spread_pct = 0.03, vol = 2_000_000.0)
        g_dates = copy(gs.dates)
        g_opn = copy(gs.open); g_hi = copy(gs.high); g_lo = copy(gs.low); g_cl = copy(gs.close); g_vol = copy(gs.volume)
        prev_c = g_cl[end - 1]
        g_opn[end] = prev_c * 1.06
        g_lo[end] = prev_c * 1.055
        g_cl[end] = prev_c * 1.08
        g_hi[end] = prev_c * 1.09
        g_vol[end] = 5_000_000.0
        m_gap = compute_metrics("GAP1", "Capital Goods", OHLCVSeries(g_dates, g_opn, g_hi, g_lo, g_cl, g_vol))

        m_coil = compute_metrics("COIL1", "Capital Goods", flat)
        report = screen_all([m_s2, m_hi, m_etf, m_mega, m_ipo, m_bio, m_gap, m_coil], nifty, CFG)
        @test any(h -> h.symbol == "TREND1", report.stage2_trend)
        @test !any(h -> h.symbol == "BIO1", report.stage2_trend) # Healthcare excluded by default
        @test any(h -> h.symbol == "COIL1", report.ma_contraction)
        @test any(h -> h.symbol == "ADRHI", report.high_adr_momentum)
        @test any(h -> h.symbol == "IPO1", report.ipo_base)
        @test any(h -> h.symbol == "NIFTYBEES", report.liquid_etfs)
        @test any(h -> h.symbol == "MEGA1", report.megacap_liquid)
        @test any(h -> h.symbol == "GAP1", report.gap_up_continuation)
        @test !isempty(report.resilience_rs)

        mktempdir() do dir
            csv_p = write_screener_suite_csv(joinpath(dir, "screens.csv"), report)
            @test isfile(csv_p)
        end

        # LoD Calculator (strict <=50%, standard <=60%, abort >60%)
        p_strict = lod_calculator("TCS", 102.0, 100.0, 5.0, CFG) # 40% ATR
        @test startswith(p_strict.status, "GO (STRICT")
        @test p_strict.s3_lod == 100.0
        @test p_strict.t1_2r ≈ 106.0
        @test p_strict.t_4r ≈ 110.0
        @test startswith(lod_calculator("TCS", 102.8, 100.0, 5.0, CFG).status, "GO (<=60%")
        @test startswith(lod_calculator("TCS", 104.0, 100.0, 5.0, CFG).status, "ABORT")

        # Multi-tier ATR% profit-scaling ladder (4x/6x/8x/10x)
        ladder = atr_scale_out_ladder(100.0, 5.0)
        @test [t.multiple_atr for t in ladder] == [4.0, 6.0, 8.0, 10.0]
        @test [t.price for t in ladder] == [120.0, 130.0, 140.0, 150.0]

        # Enhanced position management cue (>4R early BE, 2-step 10-DMA -> ORL, Day 4+ add)
        e_fast = JournalEntry(entry_date = BASE_DAY - Day(1), symbol = "FAST", entry_price = 100.0, stop_price = 96.0, qty = 30)
        q_4r = base_quote(symbol = "FAST", ltp = 117.0, sma10 = 98.0, prev_close = 105.0, sma50 = 100.0, atr14 = 5.0)
        cue_4r = position_management_cue(e_fast, q_4r, BASE_DAY, CFG.holidays, CFG)
        @test startswith(cue_4r.action, "TRIM + CONSOLIDATE TO BE")

        e_old = JournalEntry(entry_date = BASE_DAY - Day(10), symbol = "OLD", entry_price = 100.0, stop_price = 96.0, qty = 30)
        q_br = base_quote(symbol = "OLD", ltp = 102.0, sma10 = 103.0, prev_close = 101.0, sma50 = 100.0, atr14 = 5.0)
        @test startswith(position_management_cue(e_old, q_br, BASE_DAY, CFG.holidays, CFG).action, "EXIT STEP 1")
        @test startswith(position_management_cue(e_old, q_br, BASE_DAY, CFG.holidays, CFG; prior_day_breached_10dma = true).action, "EXIT STEP 2")

        q_add = base_quote(symbol = "OLD", ltp = 110.0, sma10 = 105.0, prev_close = 109.0, sma50 = 100.0, atr14 = 5.0)
        cue_add = position_management_cue(e_old, q_add, BASE_DAY, CFG.holidays, CFG; consolidating = true)
        @test startswith(cue_add.add_cue, "ADD 50%")

        # Losing streak table, expectancy summary, and seeded Monte Carlo
        st = losing_streak_table(; trades = 500, win_rates = [0.30, 0.35, 0.40, 0.50])
        @test [r.expected_max_streak for r in st] == [17, 14, 12, 8]

        ex = expectancy_summary(; win_rate = 0.35, avg_win_r = 4.0, avg_loss_r = 0.67, risk_pct = 0.0035, trades = 100)
        @test ex.expectancy_r > 0.9
        @test ex.breakeven_win_rate < 0.15
        @test ex.losses_covered_per_win > 5.9

        mc = equity_curve_mc(; sims = 300, trades = 500, win_rate = 0.30, avg_win_r = 4.4, avg_loss_r = 1.0, risk_pct = 0.003, seed = 42)
        @test mc.median_return_pct > 50.0
        @test mc.p5_return_pct <= mc.median_return_pct <= mc.p95_return_pct
        @test mc.worst_max_dd_pct >= mc.median_max_dd_pct >= 0.0
    end

    @testset "Weekly Guide & X-Post Watcher" begin
        html_v1 = """
        <meta property="article:modified_time" content="2026-09-24T14:45:30.328Z" />
        <a href="https://x.com/jfsrev/status/100001">post1</a>
        <a href="https://twitter.com/jfsrev/status/100002">post2</a>
        <a href="https://x.com/denis__hamel/status/300001">study1</a>
        <img src="https://substackcdn.com/image/fetch/https%3A%2F%2Fsubstack-post-media.s3.amazonaws.com%2Fpublic%2Fimages%2F11111111-1111-1111-1111-111111111111_800x600.png" />
        """
        html_v2 = """
        <meta property="article:modified_time" content="2027-01-05T10:00:00.000Z" />
        <a href="https://x.com/jfsrev/status/100001">post1</a>
        <a href="https://x.com/jfsrev/status/100002">post2</a>
        <a href="https://x.com/jfsrev/status/200003">post3</a>
        <a href="https://x.com/denis__hamel/status/300001">study1</a>
        <a href="https://x.com/pedma7/status/300002">study2</a>
        <img src="https://substackcdn.com/image/fetch/https%3A%2F%2Fsubstack-post-media.s3.amazonaws.com%2Fpublic%2Fimages%2F11111111-1111-1111-1111-111111111111_800x600.png" />
        <img src="https://substackcdn.com/image/fetch/https%3A%2F%2Fsubstack-post-media.s3.amazonaws.com%2Fpublic%2Fimages%2F22222222-2222-2222-2222-222222222222_1200x900.jpeg" />
        """
        rss_v1 = "<rss><channel><item><link>https://jfsrev.substack.com/p/a</link></item></channel></rss>"
        rss_v2 = "<rss><channel><item><link>https://jfsrev.substack.com/p/a</link></item><item><link><![CDATA[https://jfsrev.substack.com/p/b]]></link></item></channel></rss>"

        p1 = parse_guide_html(html_v1)
        @test p1.modified_time == "2026-09-24T14:45:30.328Z"
        @test p1.x_status_ids == ["100001", "100002"]
        @test p1.curated_x_links == ["https://x.com/denis__hamel/status/300001"]
        @test p1.guide_images == ["11111111-1111-1111-1111-111111111111_800x600.png"]
        @test parse_rss_feed(rss_v2) == ["https://jfsrev.substack.com/p/a", "https://jfsrev.substack.com/p/b"]

        mktempdir() do dir
            st = joinpath(dir, "state.json")
            rp = joinpath(dir, "report.md")
            r1 = check_guide_updates(; state_path = st, report_path = rp, html_fetcher = () -> html_v1, rss_fetcher = () -> rss_v1)
            @test r1.diff.has_changes == false
            @test isfile(st) && isfile(rp)

            r2 = check_guide_updates(; state_path = st, report_path = rp, html_fetcher = () -> html_v2, rss_fetcher = () -> rss_v2)
            @test r2.diff.has_changes == true
            @test r2.diff.modified_changed == true
            @test r2.diff.new_x_ids == ["200003"]
            @test r2.diff.new_curated_x_links == ["https://x.com/pedma7/status/300002"]
            @test r2.diff.new_guide_images == ["22222222-2222-2222-2222-222222222222_1200x900.jpeg"]
            @test r2.diff.new_rss_links == ["https://jfsrev.substack.com/p/b"]
            @test occursin("CHANGES DETECTED", read(rp, String))
        end
    end

    @testset "Substack Detailed Audit Additions" begin
        # JS-LIN-01: Rule 16 objective price linearity score
        s_lin = make_stage2_series(40; start_px = 100.0, step_pct = 0.004, spread_pct = 0.015, vol = 1_000_000.0)
        lin = price_linearity_score(s_lin; window = 20)
        @test lin.r2 !== nothing && lin.r2 > 0.9
        @test lin.is_linear == true

        chop_vals = [100.0 + (iseven(i) ? 6.0 : -6.0) for i in 1:40]
        s_chop = make_series(chop_vals; spread_pct = 0.04, vol = 1_000_000.0)
        @test price_linearity_score(s_chop; window = 20).is_linear == false

        # JS-REENTRY-01: Re-entry sizing caps combined loss within -1.0R
        rp_ok = reentry_sizing_plan(102.0, 100.0, CFG; prior_loss_r = 0.67, max_total_loss_r = 1.0)
        @test rp_ok.status == "ALLOW"
        @test rp_ok.remaining_risk_r ≈ 0.33 atol = 1e-3
        @test rp_ok.qty * rp_ok.risk_per_share <= rp_ok.remaining_risk_inr + 1e-6

        rp_no = reentry_sizing_plan(102.0, 100.0, CFG; prior_loss_r = 1.0, max_total_loss_r = 1.0)
        @test rp_no.status == "NO_BUDGET"
        @test rp_no.qty == 0

        # JS-DAY0-01: Optional Day-0 50% EOD cut when no overnight cushion
        e_d0 = JournalEntry(entry_date = BASE_DAY, symbol = "DAY0", entry_price = 100.0, stop_price = 96.0, qty = 30)
        q_flat = base_quote(symbol = "DAY0", ltp = 100.5, sma10 = 98.0, prev_close = 99.0, sma50 = 95.0, atr14 = 5.0)
        @test occursin("NO CUSHION", position_management_cue(e_d0, q_flat, BASE_DAY, CFG.holidays, CFG).action)
        q_cush = base_quote(symbol = "DAY0", ltp = 104.0, sma10 = 98.0, prev_close = 99.0, sma50 = 95.0, atr14 = 5.0)
        @test startswith(position_management_cue(e_d0, q_cush, BASE_DAY, CFG.holidays, CFG).action, "DAY-0: HOLD")

        # JS-MR-01 & JS-IREV-01: Mean-reversion pullback & Focus Intraday Reversal screens
        mr_s = make_stage2_series(260; start_px = 100.0, step_pct = 0.0020, spread_pct = 0.04, vol = 2_000_000.0)
        mr_cl = copy(mr_s.close); mr_op = copy(mr_s.open); mr_hi = copy(mr_s.high); mr_lo = copy(mr_s.low)
        # Pull last bar slightly back toward 10/20-DMA while staying above 50-DMA
        mr_cl[end] = (sum(mr_cl[(end - 19):end]) / 20.0) * 1.005
        mr_op[end] = mr_cl[end] * 0.99
        mr_lo[end] = mr_lo[end - 1] * 0.985
        mr_hi[end] = mr_cl[end] * 1.005
        m_mr = compute_metrics("MR1", "Capital Goods", OHLCVSeries(mr_s.dates, mr_op, mr_hi, mr_lo, mr_cl, mr_s.volume))
        @test any(h -> h.symbol == "MR1", screen_mean_reversion_pullback([m_mr], CFG))
        @test any(h -> h.symbol == "MR1", screen_focus_intraday_reversal([m_mr], CFG))

        # JS-DATES-01: Annual NSE & global market structure dates (last-Tuesday NSE expiry)
        evs_2026 = annual_market_events(2026; holidays = CFG.holidays)
        @test !isempty(evs_2026)
        @test any(e -> e.date == Date(2026, 12, 29) && e.name == "NSE Monthly F&O Expiry", evs_2026)
        @test any(e -> e.scope == "GLOBAL" && occursin("MSCI", e.name), evs_2026)
        @test any(e -> e.scope == "NSE" && occursin("Nifty Semi-Annual", e.name), evs_2026)
        up = upcoming_market_events(Date(2026, 12, 20); within_days = 15, holidays = CFG.holidays)
        @test any(e -> e.date == Date(2026, 12, 29), up)
    end

    @testset "Confluence, 4-Bucket Watchlists, 15:05 Window & Sheets Sync" begin
        # Anti-chase flags: 4+ up days, 20-DMA rejection, earnings <= 5d
        up_closes = [100.0 + i for i in 1:30]
        s_up = make_series(up_closes; spread_pct = 0.01, vol = 1_000_000.0)
        ac_up = compute_anti_chase_flags(s_up; today = s_up.dates[end], earnings_date = s_up.dates[end] + Day(3))
        @test ac_up.up_days_4plus == true
        @test ac_up.earnings_within_5d == true
        @test ac_up.has_any_flag == true
        @test occursin("4+UP", ac_up.label) && occursin("EARN<=5D", ac_up.label)

        # 20-DMA rejection candle: high above SMA20, close below SMA20 in lower half
        rej_base = fill(100.0, 25)
        s_rej_tmp = make_series(rej_base; spread_pct = 0.01, vol = 1_000_000.0)
        r_hi = copy(s_rej_tmp.high); r_lo = copy(s_rej_tmp.low); r_cl = copy(s_rej_tmp.close); r_op = copy(s_rej_tmp.open)
        r_hi[end] = 102.0; r_lo[end] = 96.0; r_op[end] = 101.0; r_cl[end] = 97.0
        s_rej = OHLCVSeries(s_rej_tmp.dates, r_op, r_hi, r_lo, r_cl, s_rej_tmp.volume)
        @test detect_dma20_rejection(s_rej) == true

        # Confluence report & 4-bucket feeds (Focus strictly <= 5)
        nifty = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        metrics = [
            compute_metrics("SYM$(i)", i <= 5 ? "Capital Goods" : "IT", make_stage2_series(260; start_px = 150.0 + 10i, step_pct = 0.0020, spread_pct = 0.04, vol = 2_000_000.0))
            for i in 1:10
        ]
        suite = screen_all(metrics, nifty, CFG)
        conf = build_confluence_report(metrics, nifty, suite, CFG)
        @test !isempty(conf.ranked_candidates)
        @test length(conf.focus) <= 5
        @test length(conf.top_themes) >= 2
        @test conf.ranked_candidates[1].screen_hit_count >= conf.ranked_candidates[end].screen_hit_count

        # Safe CSV exporters for confluence, buckets, themes, and EOD cache
        mktempdir() do dir
            @test isfile(write_confluence_csv(joinpath(dir, "conf.csv"), conf))
            @test isfile(write_watchlist_buckets_csv(joinpath(dir, "bkt.csv"), conf))
            @test isfile(write_themes_csv(joinpath(dir, "thm.csv"), conf))
            @test isfile(write_eod_cache_csv(joinpath(dir, "eod.csv"), metrics))
        end

        # Dual live windows (09:45 entry & 15:05 exit)
        @test classify_live_window(DateTime(2026, 12, 30, 9, 10)) == "PRE_OPEN"
        @test classify_live_window(DateTime(2026, 12, 30, 9, 30)) == "OPENING_RANGE"
        @test classify_live_window(DateTime(2026, 12, 30, 9, 45)) == "09:45_ENTRY"
        @test classify_live_window(DateTime(2026, 12, 30, 12, 0)) == "INTRADAY"
        @test classify_live_window(DateTime(2026, 12, 30, 15, 5)) == "15:05_EXIT"
        @test classify_live_window(DateTime(2026, 12, 30, 16, 0)) == "AFTER_HOURS"

        e_d0 = JournalEntry(entry_date = BASE_DAY, symbol = "BELOW", entry_price = 100.0, stop_price = 96.0, qty = 20)
        q_d0 = base_quote(symbol = "BELOW", ltp = 98.5, sma10 = 97.0, prev_close = 99.0, sma50 = 95.0, atr14 = 5.0)
        @test occursin("CUT 50%", evaluate_1505_exit_window(e_d0, q_d0, BASE_DAY, CFG.holidays, CFG; sma20 = 94.0).action)

        d3 = prev_trading_day(prev_trading_day(prev_trading_day(BASE_DAY, CFG.holidays), CFG.holidays), CFG.holidays)
        e_d3 = JournalEntry(entry_date = d3, symbol = "DAY3", entry_price = 100.0, stop_price = 96.0, qty = 20)
        q_d3 = base_quote(symbol = "DAY3", ltp = 101.0, sma10 = 99.0, prev_close = 100.5, sma50 = 95.0, atr14 = 5.0)
        @test occursin("T+3", evaluate_1505_exit_window(e_d3, q_d3, BASE_DAY, CFG.holidays, CFG; sma20 = 96.0).action)

        q_b20 = base_quote(symbol = "DAY3", ltp = 95.0, sma10 = 99.0, prev_close = 100.0, sma50 = 94.0, atr14 = 5.0)
        @test occursin("20-DMA BREACH", evaluate_1505_exit_window(e_d3, q_b20, BASE_DAY, CFG.holidays, CFG; sma20 = 97.0).action)

        # Concurrent batch fetcher (offline stub)
        entries = [UniverseEntry("SYM1", "Capital Goods"), UniverseEntry("BAD", "IT")]
        b_res = fetch_daily_batch(entries; max_concurrency = 2, fetcher = (sym, _) -> sym == "BAD" ? error("boom") : metrics[1].history)
        @test length(b_res.metrics) == 1 && b_res.metrics[1].symbol == "SYM1"
        @test length(b_res.failed) == 1 && b_res.failed[1][1] == "BAD"

        # Google Sheets payload builders & hard write-protection guard (CI T35 exact row indices!)
        cfg_rows = build_config_export_rows(CFG)
        @test cfg_rows[1][1] == "key"
        @test cfg_rows[2][1] == "schema_version"
        @test cfg_rows[3][1] == "capital_inr" && cfg_rows[3][2] == 55000.0        # B4
        @test cfg_rows[10][1] == "market_regime" && cfg_rows[10][2] == "Selective" # B11
        @test cfg_rows[12][1] == "lod_cap_atr_active" && cfg_rows[12][2] == 0.6    # B13

        ev = analyse_evening(metrics, Dict(CFG.benchmarks.nifty => nifty), CFG)
        ev_updates = build_evening_sheet_updates(ev, conf, metrics, CFG)
        @test sync_to_google_sheets(ev_updates; dry_run = true).status == "DRY_RUN"
        @test sync_to_google_sheets(ev_updates; sa_json = "", sheet_id = "").status == "SKIPPED"
        @test_throws ArgumentError sync_to_google_sheets(["'Trade Journal'!A1:B2" => Vector{Any}[Any["x"]]]; dry_run = true)
        @test_throws ArgumentError sync_to_google_sheets(["'AI Messages'!A1:B2" => Vector{Any}[Any["x"]]]; dry_run = true)

        # Live sheet payload builder (CI T24: K=sma50, L=atr14, M=vars, N=vars)
        lp = LivePayload("live", CFG.version, "OK", "ok", "2026-12-30 15:05 IST", "DELAYED", 1.2, 0.002, false, 1, [q_d0], Tuple{String, String}[])
        live_updates = build_live_sheet_updates(lp, CFG; window = "15:05_EXIT", closing_cues = [evaluate_1505_exit_window(e_d0, q_d0, BASE_DAY, CFG.holidays, CFG; sma20 = 94.0)], schema = load_sheet_schema("v4"))
        @test sync_to_google_sheets(live_updates; dry_run = true).status == "DRY_RUN"
        live_data = only([u.second for u in live_updates if startswith(u.first, "'Live Auto-Scanner'!A3:")])
        @test live_data[1][11] == 95.0 # Col K: 50-DMA
        @test live_data[1][12] == 5.0  # Col L: ATR(14) (NOT price!)
        @test 0.45 <= (live_data[1][6] / (live_data[1][12] / live_data[1][9])) <= 2.2

        # Real RS256 JWT signing with ephemeral RSA key via openssl
        mktempdir() do dir
            kp = joinpath(dir, "test_key.pem")
            run(pipeline(`openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out $(kp)`, stderr = devnull))
            pem = read(kp, String)
            jwt = sign_rs256_jwt(Dict("client_email" => "test@example.iam.gserviceaccount.com", "private_key" => pem); now_epoch = 1_700_000_000)
            parts = split(jwt, '.')
            @test length(parts) == 3
            @test all(!isempty, parts)
        end
    end

    @testset "All-India (NSE+BSE) Universe Sync & 2-Stage Funnel" begin
        eq_l_csv = """
        SYMBOL,NAME OF COMPANY, SERIES, DATE OF LISTING, PAID UP VALUE, MARKET LOT, ISIN NUMBER, FACE VALUE
        ABB,ABB India Limited,EQ,08-FEB-1995,2,1,INE117A01022,2
        NEWIPO,New IPO Ltd,EQ,01-OCT-2026,10,1,INE999Z01011,10
        SMENAME,Ignored SME,SM,01-JAN-2025,10,1000,INE888Z01011,10
        """
        nse_bhav_csv = """
        TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,LastPric,PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd,SsnId,NewBrdLotQty
        2026-12-30,2026-12-30,CM,NSE,STK,1,INE117A01022,ABB,EQ,,,,,ABB INDIA,7500,7600,7450,7470,7470,7520,,7470,,,50000,373500000,1000,F1,1
        2026-12-30,2026-12-30,CM,NSE,STK,2,INE999Z01011,NEWIPO,EQ,,,,,NEW IPO,200,210,198,205,205,200,,205,,,200000,41000000,500,F1,1
        """
        bse_bhav_csv = """
        TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,LastPric,PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd,SsnId,NewBrdLotQty
        2026-12-30,2026-12-30,CM,BSE,STK,500002,INE117A01022,ABB,A,,,,,ABB INDIA,7500,7600,7450,7470,7470,7520,,7470,,,5000,37350000,100,F1,1
        2026-12-30,2026-12-30,CM,BSE,STK,599999,INE777B01011,BSEONLY,B,,,,,BSE ONLY CO,100,105,99,104,104,100,,104,,,1000000,104000000,200,F1,1
        2026-12-30,2026-12-30,CM,BSE,STK,588888,INE666B01011,PENNYCO,X,,,,,PENNY CO,4,4.2,3.9,4.0,4.0,4.0,,4.0,,,100000,400000,10,F1,1
        """
        m_nse = parse_nse_equity_l(eq_l_csv)
        @test haskey(m_nse, "INE117A01022") && haskey(m_nse, "INE999Z01011")
        @test !haskey(m_nse, "INE888Z01011") # SM excluded

        b_nse = parse_udiff_bhavcopy(nse_bhav_csv, "NSE")
        b_bse = parse_udiff_bhavcopy(bse_bhav_csv, "BSE")
        @test b_nse["INE117A01022"].turnover_cr ≈ 37.35 atol = 1e-2

        prev = [IndiaUniverseRow("OLDCO", "OLDCO.NS", "INE000A01011", "NSE", "EQ", Date(2015, 1, 1), "IT", true, 20.0, 500.0)]
        merged = merge_india_universe(m_nse, b_nse, b_bse; industry_map = Dict("ABB" => "Capital Goods"), prev_rows = prev)
        @test count(r -> r.isin == "INE117A01022", merged) == 1 # ISIN deduplicated!
        abb = only(filter(r -> r.isin == "INE117A01022", merged))
        @test abb.exchange == "NSE" && abb.yahoo_ticker == "ABB.NS" && abb.industry == "Capital Goods"
        bseo = only(filter(r -> r.isin == "INE777B01011", merged))
        @test bseo.exchange == "BSE" && bseo.yahoo_ticker == "BSEONLY.BO"
        old = only(filter(r -> r.isin == "INE000A01011", merged))
        @test old.active_flag == false # delisted retired cleanly

        # Diff & <=180d IPO tagging
        diff = diff_india_universe(prev, merged; today = Date(2026, 12, 31))
        @test length(diff.added) == 4
        @test [r.symbol for r in diff.delisted] == ["OLDCO"]
        @test [r.symbol for r in diff.ipos_180d] == ["NEWIPO"]

        # Stage-1 Bhavcopy funnel keeps liquid NSE+BSE + recent IPO, drops penny/illiquid
        surv = stage1_bhavcopy_filter(merged; min_liq_cr = 7.5, min_price = 10.0, today = Date(2026, 12, 31))
        surv_syms = Set(r.symbol for r in surv)
        @test "ABB" in surv_syms && "BSEONLY" in surv_syms && "NEWIPO" in surv_syms
        @test !("PENNYCO" in surv_syms) && !("OLDCO" in surv_syms)

        # Round-trip save/load CSV
        mktempdir() do dir
            p = joinpath(dir, "india_universe.csv")
            save_india_universe(p, merged)
            loaded = load_india_universe(p)
            @test length(loaded) == length(merged)
            @test any(r -> r.yahoo_ticker == "BSEONLY.BO", loaded)
        end
    end

    @testset "TODAY Queue Collision Fix, Providers, Pharma Guard, Types/Macros & OHLCV Cache" begin
        # 1. Evening NEVER overwrites TODAY!A32:O46; routes Top 5 Themes to TODAY!A48:G52 + Watchlist_Buckets tab
        nifty = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        ms = [
            compute_metrics("ENG$(i)", i <= 2 ? "Capital Goods" : "IT", make_stage2_series(260; start_px = 150.0 + 10i, step_pct = 0.0020, spread_pct = 0.04, vol = 2_000_000.0))
            for i in 1:4
        ]
        ev = analyse_evening(ms, Dict(CFG.benchmarks.nifty => nifty), CFG)
        suite = screen_all(ms, nifty, CFG)
        conf = build_confluence_report(ms, nifty, suite, CFG)
        ev_u = build_evening_sheet_updates(ev, conf, ms, CFG; include_bucket_tab = true, provider_statuses = [ProviderStatus("Bhavcopy_vs_Yahoo", "OK", 5, 4, "avg_diff=0.05%")], schema = load_sheet_schema("v4"))
        @test !any(u -> startswith(u.first, "'TODAY'!A32:"), ev_u)
        @test any(u -> u.first == "'TODAY'!A48:G52", ev_u)
        @test any(u -> startswith(u.first, "'Watchlist_Buckets'!A1:H"), ev_u)
        t_grid = only([u.second for u in ev_u if u.first == "'Scan Candidates'!P6:Y65"])
        @test length(t_grid) == 60
        @test count(r -> r[10] != "", t_grid) == count(r -> r[8] != "", t_grid) # CI T48 parity!
        @test_throws ArgumentError ensure_sheet_tab!("tok", "id", "Trade Journal")

        # 2. Live always writes exact 15x15 padded grid to TODAY!A32:O46 (zero stale trailing cols!)
        q_row = QueueRow("ENG1", "GO — KITE CNC", 10, 100.0, 99.0, 98.0, 105.0, "BUY 10", 1.8, 0.42, 101.0, 101.5, 101.2, 101.5, "2026-12-31 09:45 IST")
        formatted = format_queue_row(q_row)
        @test length(formatted) == 15
        @test formatted[1] == "ENG1" && formatted[8] == "BUY 10" && formatted[15] == "2026-12-31 09:45 IST"
        lp_q = LivePayload("live", CFG.version, "OK", "ok", "2026-12-31 09:45 IST", "DELAYED", 1.1, 0.001, false, 1, [base_quote(symbol = "ENG1", ltp = 101.0, sma10 = 99.0, prev_close = 100.0, sma50 = 95.0, atr14 = 5.0)], Tuple{String, String}[])
        live_u = build_live_sheet_updates(lp_q, CFG; window = "09:45_ENTRY", queue_rows = [q_row])
        q_grid = only([u.second for u in live_u if u.first == "'TODAY'!A32:O46"])
        @test length(q_grid) == 15
        @test all(r -> length(r) == 15, q_grid)
        @test q_grid[1][1] == "ENG1" && q_grid[1][8] == "BUY 10"
        @test all(==(""), q_grid[2]) # unused row fully cleared!

        # 3. Strict Healthcare/Pharma/Biotech guard catches unclassified Pharma tickers
        @test is_health_pharma_excluded("JUBLPHARMA.NS", "Unclassified", CFG.evening.exclude_industries) == true
        @test is_health_pharma_excluded("SUDEEPPHRM.NS", "Unclassified", CFG.evening.exclude_industries) == true
        @test is_health_pharma_excluded("UJINPHARMA.NS", "", CFG.evening.exclude_industries) == true
        @test is_health_pharma_excluded("METROPOLIS.NS", "Unclassified", CFG.evening.exclude_industries) == true
        @test is_health_pharma_excluded("XYZ", "Diagnostics & Labs", CFG.evening.exclude_industries) == true
        @test is_health_pharma_excluded("ENGINERSIN.NS", "Capital Goods", CFG.evening.exclude_industries) == false

        # 4. Screener.in HTML parser & cache round-trip
        sample_html = """
        <div id="top-ratios">
          <li><span class="name">Market Cap</span><span class="number">14,520</span></li>
          <li><span class="name">Stock P/E</span><span class="number">42.5</span></li>
          <li><span class="name">ROCE</span><span class="number">15.2</span></li>
          <li><span class="name">ROE</span><span class="number">12.1</span></li>
        </div>
        <a href="/market/IN06/">Healthcare</a>
        <a href="/market/IN06/IN0601/">Pharmaceuticals</a>
        <section id="quarters"><table>
          <tr><td>Sales +</td><td>1,000</td><td>1,050</td><td>1,100</td><td>1,120</td><td>1,300</td></tr>
          <tr><td>EPS in Rs</td><td>10.0</td><td>11.0</td><td>12.0</td><td>12.5</td><td>14.0</td></tr>
        </table></section>
        <section id="shareholding"><table>
          <tr><td>Promoters +</td><td>50.1</td><td>50.7</td></tr>
        </table></section>
        """
        rec = parse_screener_html("JUBLPHARMA.NS", sample_html; fetched_at = Date(2026, 12, 31))
        @test rec.symbol == "JUBLPHARMA"
        @test rec.sector == "Healthcare" && rec.industry == "Pharmaceuticals"
        @test rec.market_cap_cr ≈ 14520.0
        @test rec.stock_pe ≈ 42.5
        @test rec.sales_yoy_pct ≈ 30.0
        @test rec.eps_yoy_pct ≈ 40.0
        @test rec.promoter_pct ≈ 50.7 && rec.free_float_pct ≈ 49.3
        mktempdir() do dir
            cp = joinpath(dir, "fund.csv")
            save_fundamentals_cache(cp, Dict("JUBLPHARMA" => rec))
            loaded_f = load_fundamentals_cache(cp)
            @test haskey(loaded_f, "JUBLPHARMA") && loaded_f["JUBLPHARMA"].industry == "Pharmaceuticals"
        end

        # 5. Chartink fail-soft fallback (never crashes on 403/bot gate)
        ck_res = fetch_data(ChartinkSource(), "test"; get_fn = _ -> HTTP.Response(403, "blocked"))
        @test isempty(ck_res.symbols) && ck_res.status.status == "FALLBACK"

        # 6. Bhavcopy vs Yahoo cross-verification
        irows = [IndiaUniverseRow("ENG1", "ENG1.NS", "INE000A01001", "NSE", "EQ", Date(2015, 1, 1), "Capital Goods", true, 50.0, ms[1].close)]
        ver = verify_bhavcopy_vs_yahoo(irows, ms)
        @test ver.compared_n == 1 && ver.avg_diff_pct == 0.0 && ver.status.status == "OK"

        # 7. Idiomatic Julia 1.13 domain types, multiple dispatch & declarative macros
        @test regime_risk_pct(AggressiveRegime(), CFG) == 0.005
        @test regime_risk_pct(SelectiveRegime(), CFG) == 0.0035
        @test regime_risk_pct(DefensiveRegime(), CFG) == 0.0025
        @test lod_cap_atr(DefensiveRegime(), CFG) == 0.50
        @test requires_rvol(CashEquity(), SelectiveRegime()) == true
        @test requires_rvol(LiquidETF(), SelectiveRegime()) == false
        @test requires_rvol(MegaCapEquity(), SelectiveRegime()) == false
        @test length(REGISTERED_SCREENERS) >= 4
        @test length(REGISTERED_GUIDE_RULES) >= 8
        @test SCR_STAGE2_CORE.predicate isa Function

        # 8. Incremental OHLCV cache merge, split detection & save/load round-trip
        base_s = make_stage2_series(240; start_px = 100.0, step_pct = 0.001)
        new_d = [base_s.dates[end] + Day(k) for k in 1:3]
        inc_s = OHLCVSeries(new_d, fill(base_s.close[end], 3), fill(base_s.close[end] + 1, 3), fill(base_s.close[end] - 1, 3), fill(base_s.close[end] + 0.5, 3), fill(1_000_000.0, 3))
        merged_s, reset_flag = merge_ohlcv(base_s, inc_s; max_bars = 320)
        @test !reset_flag && length(merged_s) == 243
        # Split discontinuity (>15% on overlapping date) triggers reset
        split_s = OHLCVSeries([base_s.dates[end]], [base_s.close[end] * 0.5], [base_s.close[end] * 0.51], [base_s.close[end] * 0.49], [base_s.close[end] * 0.5], [2_000_000.0])
        _, split_reset = merge_ohlcv(base_s, split_s)
        @test split_reset == true
        mktempdir() do dir
            ocp = joinpath(dir, "ohlcv.csv")
            save_ohlcv_cache(ocp, Dict("ENG1" => merged_s))
            loaded_c = load_ohlcv_cache(ocp)
            @test haskey(loaded_c, "ENG1") && length(loaded_c["ENG1"]) == 243
        end
    end

    @testset "Julia 1.13+ Audit Cleanup v4.1.2 (Hygiene, Typed Errors, Generic Zero-Alloc, Aqua & JET)" begin
        # 1. Macro hygiene: @screener resolves _register_screener! & ScreenerSpec inside JeffSunNSE from an isolated module
        mod = Module()
        Core.eval(mod, :(using JeffSunNSE))
        Core.eval(mod, :(@screener HYG_SCR "SCR-HYG" "hygiene check" (m, cfg) -> m.stage2))
        @test isdefined(mod, :HYG_SCR)
        @test getfield(mod, :HYG_SCR) isa ScreenerSpec
        @test !isdefined(mod, :_register_screener!) # private helper NOT leaked into caller!
        filter!(s -> s.id != "SCR-HYG", REGISTERED_SCREENERS)

        # Plain register_guide_rule! works cleanly
        gr = register_guide_rule!("JS-TEST-TMP", "Temp", "QA", "implemented", "runtests.jl", "note")
        @test gr isa GuideRuleMeta
        filter!(r -> r.id != "JS-TEST-TMP", REGISTERED_GUIDE_RULES)

        # 2. Concrete screener Tuple (zero dynamic dispatch over abstract Vector{ScreenerSpec})
        @test CORE_SCREENERS isa Tuple
        @test isconcretetype(typeof(CORE_SCREENERS))
        @test length(CORE_SCREENERS) == 4

        # 3. Typed exception hierarchy (all inherit JeffSunError <: Exception)
        e_sh = SheetsAPIError("values:batchUpdate", 400, "bad range")
        e_cv = CoverageError(10, 500, 450, "too low")
        e_yh = YahooFetchError("TEST.NS", "empty")
        e_bh = BhavcopyNotFoundError("BSE", Date(2026, 12, 31), 10)
        for e in (e_sh, e_cv, e_yh, e_bh)
            @test e isa JeffSunError && e isa Exception
            @test !isempty(sprint(showerror, e))
        end
        @test_throws CoverageError analyse_evening(StockMetrics[], Dict{String, DailyOHLCV}(), CFG)

        # 4. Parameterized OHLCVSeries, generic Float32 indicators & zero-alloc view_series
        cl32 = Float32[100.0f0 + 0.5f0 * i for i in 1:60]
        ds60 = [Date(2026, 1, 1) + Day(i) for i in 1:60]
        s32 = OHLCVSeries(ds60, cl32 .- 0.2f0, cl32 .+ 1.0f0, cl32 .- 1.0f0, cl32, fill(1000.0f0, 60))
        @test s32 isa OHLCVSeries{Float32, Vector{Float32}, Vector{Date}}
        @test sma_last(cl32, 20) isa Float32
        @test ema_last(cl32, 20) isa Float32
        sv = view_series(s32, 10, 40)
        @test length(sv) == 31
        @test sv.close isa SubArray

        # Zero-allocation assertions after warmup
        cl64 = Float64.(cl32)
        sma_last(cl64, 20); ema_last(cl64, 20); view_series(s32, 10, 40)
        @test (@allocated sma_last(cl64, 20)) == 0
        @test (@allocated ema_last(cl64, 20)) == 0
        @test (@allocated view_series(s32, 10, 40)) == 0

        # 5. Concrete FetchStats @atomic struct (declared `public`, not exported!)
        fs = JeffSunNSE.FetchStats()
        @atomic fs.incremental_n += 3
        @atomic fs.full_n += 1
        @test @atomic(fs.incremental_n) == 3 && @atomic(fs.full_n) == 1

        # 6. Aqua.jl package quality checks
        @testset "Aqua.jl" begin
            Aqua.test_all(
                JeffSunNSE;
                ambiguities = false, # Base/HTTP external ambiguities excluded
                stale_deps = (ignore = [:YAML],), # YAML is used by julia/tools/guide_coverage.jl & generate_audit.jl
            )
            @test isempty(Test.detect_ambiguities(JeffSunNSE))
        end

        # 7. JET.jl static type-stability & call checks on hot paths
        @testset "JET.jl" begin
            s_ok = make_stage2_series(60; start_px = 100.0, step_pct = 0.002)
            JET.@test_opt target_modules = (JeffSunNSE,) sma_last(cl64, 20)
            JET.@test_opt target_modules = (JeffSunNSE,) ema_last(cl64, 20)
            JET.@test_call target_modules = (JeffSunNSE,) compute_metrics("JET1", "Capital Goods", s_ok)
        end
    end

    @testset "v5 Sheet Schema, Live Sheet Data Bug Fixes & JS-CHASE-01" begin
        # 1. Config-driven schema loader (v4 legacy & v5 clean 10-tab lean zero-#REF!)
        s_v4 = load_sheet_schema("v4")
        s_v5 = load_sheet_schema("v5")
        @test s_v4.ranges["today_queue"] == "'TODAY'!A32:O46"
        @test s_v4.ranges["section_c"] == "'Scan Candidates'!A71:N96"
        @test s_v5.ranges["today_queue"] == "'TODAY'!A32:O46"
        @test s_v5.ranges["config_export_prefix"] == "'Settings'!A76:F"
        @test s_v5.ranges["watchlist_buckets_tab"] == "Watchlist_Feed"
        @test s_v5.ranges["live_scanner_prefix"] == "'Watchlist_Feed'!J3:W"
        @test s_v5.ranges["guide_status"] == "'Rules & Guide'!P1:P1"

        # 2. Atomic Section C write (ticker-ordered 26-row matrix, Col B Cat/Industry backfilled, blank-padded)
        q1 = base_quote(symbol = "ENGINERSIN.NS", ltp = 340.0, sma10 = 335.0, prev_close = 338.0, sma50 = 320.0, atr14 = 10.0)
        q2 = base_quote(symbol = "CYIENT.NS", ltp = 1420.0, sma10 = 1400.0, prev_close = 1410.0, sma50 = 1350.0, atr14 = 40.0)
        imap = Dict("ENGINERSIN" => "Construction", "CYIENT" => "Information Technology")
        sec_c = format_section_c_rows([q2, q1]; symbol_order = ["ENGINERSIN", "CYIENT"], total_rows = 26, industry_map = imap)
        @test length(sec_c) == 26
        @test all(r -> length(r) == 14, sec_c)
        @test sec_c[1][1] == "ENGINERSIN" && sec_c[1][2] == "Construction" && sec_c[1][9] == 340.0
        @test sec_c[2][1] == "CYIENT" && sec_c[2][2] == "Information Technology" && sec_c[2][9] == 1420.0
        @test all(==(""), sec_c[3])

        # 3. Live payload writes Section C A71:N96 + mirrors Nifty Gap on TODAY!D25 & Dashboard!B66
        lp_gap = LivePayload("live", CFG.version, "OK", "ok", "2026-12-31 09:45 IST", "DELAYED", 1.1, 0.021, true, 2, [q2, q1], Tuple{String, String}[])
        live_u = build_live_sheet_updates(lp_gap, CFG; window = "09:45_ENTRY", symbol_order = ["ENGINERSIN", "CYIENT"], industry_map = imap, schema = s_v4)
        sec_c_live = only([u.second for u in live_u if u.first == "'Scan Candidates'!A71:N96"])
        @test sec_c_live[1][2] == "Construction" && sec_c_live[2][2] == "Information Technology"
        t_gap = only([u.second[1][1] for u in live_u if u.first == "'TODAY'!D25:D25"])
        d_gap = only([u.second[1][1] for u in live_u if u.first == "'Dashboard & Sizing'!B66:B66"])
        @test t_gap == d_gap && occursin("CAUTION", t_gap)

        # 4. TODAY!A47:G47 clean TOP 5 THEMES header + Top 5 Themes enforces >=5 stocks & excludes Pharma/Healthcare
        nifty = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        ms_themes = vcat(
            [compute_metrics("CG$(i).NS", "Capital Goods", make_stage2_series(260; start_px = 150.0 + i, step_pct = 0.002, spread_pct = 0.04, vol = 2_000_000.0)) for i in 1:6],
            [compute_metrics("PH$(i).NS", "Pharmaceuticals", make_stage2_series(260; start_px = 250.0 + i, step_pct = 0.003, spread_pct = 0.04, vol = 2_000_000.0)) for i in 1:6],
            [compute_metrics("SOLO1.NS", "Packaging", make_stage2_series(260; start_px = 180.0, step_pct = 0.004, spread_pct = 0.04, vol = 2_000_000.0))],
            [compute_metrics("UNC1.NS", "Unclassified", make_stage2_series(260; start_px = 200.0, step_pct = 0.002, spread_pct = 0.04, vol = 2_000_000.0))],
        )
        su = screen_all(ms_themes, nifty, CFG)
        cf = build_confluence_report(ms_themes, nifty, su, CFG)
        @test all(t -> t.stocks >= 5, cf.top_themes)
        @test all(t -> t.industry != "Pharmaceuticals" && t.industry != "Packaging" && t.industry != "Unclassified", cf.top_themes)
        @test any(t -> t.industry == "Capital Goods", cf.top_themes)

        # 5. Watchlist_Buckets strips .NS/.BO suffixes & backfills Unclassified industries
        b_rows = build_watchlist_bucket_rows(cf; industry_map = Dict("UNC1" => "Specialty Chemicals"))
        sym_cells = [r[2] for r in b_rows[2:end] if r[1] != "TOP 5 THEME"]
        @test all(s -> !endswith(s, ".NS") && !endswith(s, ".BO"), sym_cells)
        unc_rows = filter(r -> r[2] == "UNC1", b_rows)
        if !isempty(unc_rows)
            @test unc_rows[1][3] == "Specialty Chemicals"
        end

        ev = analyse_evening(ms_themes, Dict(CFG.benchmarks.nifty => nifty), CFG)
        ev_u = build_evening_sheet_updates(ev, cf, ms_themes, CFG; include_bucket_tab = true, industry_map = Dict("UNC1" => "Specialty Chemicals"))
        hdr47 = only([u.second[1] for u in ev_u if u.first == "'TODAY'!A47:G47"])
        @test hdr47[1] == "TOP 5 THEMES"

        # 5b. v5 evening payload writes Settings!A76:F101 (never backwards!) and skips retired EOD_Cache/CSV Data tabs
        ev_v5 = build_evening_sheet_updates(ev, cf, ms_themes, CFG; include_bucket_tab = true, schema = s_v5)
        @test any(u -> u.first == "'Settings'!A76:F101", ev_v5)
        @test any(u -> startswith(u.first, "'Watchlist_Feed'!A1:H"), ev_v5)
        @test any(u -> u.first == "'Rules & Guide'!P1:P1", ev_v5)
        @test !any(u -> startswith(u.first, "'EOD_Cache'") || startswith(u.first, "'CSV Data'"), ev_v5)

        # 5c. Market Diary uses USER_ENTERED so dates become true serials (TODAY!B24 resolves latest session)
        md_new = build_market_diary_row_update([Any["2026-12-28"], Any["2026-12-30"]], ev)
        @test md_new.appended == true
        @test md_new.value_input_option == "USER_ENTERED"
        @test md_new.row == 5
        md_ref = build_market_diary_row_update([Any["2026-12-28"], Any[string(ev.as_of)]], ev)
        @test md_ref.appended == false
        @test md_ref.value_input_option == "USER_ENTERED"
        @test any(u -> startswith(u.first, "'Market Diary'!A4:A4"), md_ref.updates)
        @test any(u -> startswith(u.first, "'Market Diary'!I4:K4"), md_ref.updates)
        # Numeric serial match (e.g. from unformatted read)
        ev_serial = Dates.value(ev.as_of - Date(1899, 12, 30))
        md_ser = build_market_diary_row_update([Any[ev_serial]], ev)
        @test md_ser.appended == false && md_ser.row == 3

        # 5d. Focus & Watchlist blank-only Industry backfill (never overwrites manual cells or Total row)
        focus_sample = Vector{Any}[
            Any["ENGINERSIN", "", "", "", "", "", "", "", "", "", "", "", "Construction"],
            Any["CYIENT", "", "", "", "", "", "", "", "", "", "", "", ""],
            Any["Total Focus List", "2"],
        ]
        fb_updates = build_focus_industry_backfill_updates(focus_sample, imap)
        @test length(fb_updates) == 1
        @test fb_updates[1].first == "'Focus & Watchlist'!M4:M4"
        @test fb_updates[1].second[1][1] == "Information Technology"

        # 6. JS-CHASE-01: days_since_pivot flags missed pivots (> 0) and allows fresh day-0 pivots (== 0)
        flat_px = fill(100.0, 30)
        s_day0 = make_series(vcat(flat_px, [106.0]); spread_pct = 0.01, vol = 1_000_000.0)
        @test days_since_pivot(s_day0; breakout_window = 20) == 0
        ac0 = compute_anti_chase_flags(s_day0)
        @test ac0.missed_pivot == false

        s_late = make_series(vcat(flat_px, [106.0, 107.0, 108.0]); spread_pct = 0.01, vol = 1_000_000.0)
        @test days_since_pivot(s_late; breakout_window = 20) == 2
        ac_late = compute_anti_chase_flags(s_late)
        @test ac_late.missed_pivot == true
        @test occursin("CHASE(P+2d)", ac_late.label)

        # 7. Migration formula rewriter preserves $ anchors across column/row shifts
        mig_mod = Module(:MigrateTestMod)
        Base.include(mig_mod, joinpath(REPO_ROOT, "docs", "archive", "migrate_sheet_v5.jl"))
        f1 = "=IFERROR(INDEX('Live Auto-Scanner'!\$I\$3:\$I\$38, MATCH(A10,'Live Auto-Scanner'!\$A\$3:\$A\$38,0)), \"\")"
        r1 = Base.invokelatest(mig_mod.rewrite_sheet_formula, f1, "Live Auto-Scanner", "Watchlist_Feed"; col_shift = 9)
        @test occursin("Watchlist_Feed!\$R\$3:\$R\$38", r1)
        @test occursin("Watchlist_Feed!\$J\$3:\$J\$38", r1)
        f2 = "=AND(Config_Export!B4=Settings!B3,Config_Export!B13=Settings!B13)"
        r2 = Base.invokelatest(mig_mod.rewrite_sheet_formula, f2, "Config_Export", "Settings"; row_shift = 74)
        @test r2 == "=AND(Settings!B78=Settings!B3,Settings!B87=Settings!B13)"
        f3 = "=SUMPRODUCT(--ISERROR('Jeff Sun Guide'!A2:F377))"
        r3 = Base.invokelatest(mig_mod.rewrite_sheet_formula, f3, "Jeff Sun Guide", "Rules & Guide"; col_shift = 11)
        @test r3 == "=SUMPRODUCT(--ISERROR('Rules & Guide'!L2:Q377))"
    end

    @testset "Full Public Guide Gap Additions (JS-ID-01, JS-PEG-01, JS-SECTEXT-01)" begin
        # JS-ID-01: High ADR% + strict Inside Day passes; non-inside bar fails
        id_s = make_stage2_series(260; start_px = 100.0, step_pct = 0.0020, spread_pct = 0.05, vol = 2_000_000.0)
        id_hi = copy(id_s.high); id_lo = copy(id_s.low); id_op = copy(id_s.open); id_cl = copy(id_s.close)
        id_hi[end - 1] = id_cl[end - 1] * 1.04
        id_lo[end - 1] = id_cl[end - 1] * 0.96
        id_hi[end] = id_cl[end - 1] * 1.015
        id_lo[end] = id_cl[end - 1] * 0.985
        id_op[end] = id_cl[end - 1] * 0.995
        id_cl[end] = id_cl[end - 1] * 1.005
        m_id_ok = compute_metrics("IDOK", "Capital Goods", OHLCVSeries(id_s.dates, id_op, id_hi, id_lo, id_cl, id_s.volume))

        id_hi_bad = copy(id_hi)
        id_hi_bad[end] = id_hi[end - 1] * 1.02 # breaks above prior high -> not an inside day
        m_id_bad = compute_metrics("IDNO", "Capital Goods", OHLCVSeries(id_s.dates, id_op, id_hi_bad, id_lo, id_cl, id_s.volume))

        id_hits = screen_high_adr_inside_day([m_id_ok, m_id_bad], CFG)
        @test any(h -> h.symbol == "IDOK", id_hits)
        @test !any(h -> h.symbol == "IDNO", id_hits)

        # JS-PEG-01: Heavy-volume >=5% gap-up holding gap-day low with tight 3-day coil passes; broken gap low fails
        peg_s = make_stage2_series(260; start_px = 100.0, step_pct = 0.0010, spread_pct = 0.02, vol = 2_000_000.0)
        p_op = copy(peg_s.open); p_hi = copy(peg_s.high); p_lo = copy(peg_s.low); p_cl = copy(peg_s.close); p_vol = copy(peg_s.volume)
        gap_i = length(p_cl) - 4 # 4 sessions ago
        gap_base = p_cl[gap_i - 1]
        p_op[gap_i] = gap_base * 1.06
        p_lo[gap_i] = gap_base * 1.05
        p_hi[gap_i] = gap_base * 1.09
        p_cl[gap_i] = gap_base * 1.08
        p_vol[gap_i] = 6_000_000.0 # 3.0x avg volume
        for k in (gap_i + 1):length(p_cl)
            p_op[k] = gap_base * 1.075
            p_lo[k] = gap_base * 1.065
            p_hi[k] = gap_base * 1.085
            p_cl[k] = gap_base * 1.08
        end
        m_peg_ok = compute_metrics("PEGOK", "Capital Goods", OHLCVSeries(peg_s.dates, p_op, p_hi, p_lo, p_cl, p_vol))

        p_lo_bad = copy(p_lo)
        p_lo_bad[gap_i + 2] = gap_base * 1.01 # undercuts gap-day low -> failed PEG
        m_peg_bad = compute_metrics("PEGNO", "Capital Goods", OHLCVSeries(peg_s.dates, p_op, p_hi, p_lo_bad, p_cl, p_vol))

        peg_hits = screen_peg_delayed_reaction([m_peg_ok, m_peg_bad], CFG)
        @test any(h -> h.symbol == "PEGOK", peg_hits)
        @test !any(h -> h.symbol == "PEGNO", peg_hits)

        # JS-SECTEXT-01: >=5 non-Pharma stocks with median ext > 5.0x ATR triggers caution; Pharma & <5 excluded
        ext_ms = StockMetrics[]
        for i in 1:6
            s_ext = make_stage2_series(260; start_px = 100.0 + i, step_pct = 0.0020, spread_pct = 0.02, vol = 1_000_000.0)
            # Construct metrics with high ext_50ma_atr (>5x ATR) via sharp final rally
            ec = copy(s_ext.close); eo = copy(s_ext.open); eh = copy(s_ext.high); el = copy(s_ext.low)
            for k in (length(ec) - 9):length(ec)
                ec[k] = ec[k - 1] * 1.03
                eo[k] = ec[k - 1] * 1.005
                eh[k] = ec[k] * 1.005
                el[k] = eo[k] * 0.995
            end
            push!(ext_ms, compute_metrics("EXT$(i)", "Capital Goods", OHLCVSeries(s_ext.dates, eo, eh, el, ec, s_ext.volume)))
            push!(ext_ms, compute_metrics("PHX$(i)", "Pharmaceuticals", OHLCVSeries(s_ext.dates, eo, eh, el, ec, s_ext.volume)))
        end
        # Small cluster (<5 stocks) must be ignored
        for i in 1:3
            s_sm = make_stage2_series(260; start_px = 120.0 + i, step_pct = 0.0020, spread_pct = 0.02, vol = 1_000_000.0)
            push!(ext_ms, compute_metrics("SML$(i)", "Packaging", s_sm))
        end
        @test ext_ms[1].ext_50ma_atr !== nothing && ext_ms[1].ext_50ma_atr > 5.0
        alerts = compute_sector_extension_alerts(ext_ms, CFG; warn_atr = 5.0, min_stocks = 5)
        @test length(alerts) == 1
        @test alerts[1].industry == "Capital Goods"
        @test alerts[1].extended_caution == true
        @test alerts[1].stocks == 6

        # Surface JS-SECTEXT-01 (>5x ATR) + v5.0.1 cosmetic Sheet labels without shifting v5 coordinates
        nifty_s = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.0005, spread_pct = 0.01, vol = 0.0)
        ext_su = screen_all(ext_ms, nifty_s, CFG)
        ext_cf = build_confluence_report(ext_ms, nifty_s, ext_su, CFG)
        ext_ev = analyse_evening(ext_ms, Dict(CFG.benchmarks.nifty => nifty_s), CFG)
        s_v5_chk = load_sheet_schema("v5")
        ext_u = build_evening_sheet_updates(ext_ev, ext_cf, ext_ms, CFG; include_bucket_tab = true, schema = s_v5_chk)
        @test only([u.second[1][1] for u in ext_u if u.first == "'TODAY'!A20:A20"]) == "NEW-RISK GATES (v5.0.1)"
        @test occursin("v5.0.1", only([u.second[1][1] for u in ext_u if u.first == "'TODAY'!A29:A29"]))
        @test only([u.second[1][1] for u in ext_u if u.first == "'System_CI'!F2:F2"]) == "v5.0.1"
        t_strip = only([u.second for u in ext_u if u.first == "'TODAY'!A48:G52"])
        @test any(r -> occursin("⚠", String(r[3])), t_strip)
        wf_rows = only([u.second for u in ext_u if startswith(u.first, "'Watchlist_Feed'!A1:H")])
        @test any(r -> r[1] == "TOP 5 THEME" && occursin("⚠", String(r[3])), wf_rows)
        # Verify [ID] tag propagation in build_watchlist_bucket_rows when screen_hits includes HighADR_InsideDay
        b_id_rows = build_watchlist_bucket_rows(
            ConfluenceReport(
                ext_cf.as_of, 1,
                [ConfluenceCandidate(1, "IDTST", "Capital Goods", 100.0, 5.0, 4.0, 1.0, 50.0, 2.0, 3.0, 0.5, 0.8, false, ["Stage2", "HighADR_InsideDay", "PEG_Delayed"], 3, 1, 90.0, AntiChaseFlags(0, false, false, nothing, false, nothing, false, false, "OK"), "FOCUS", "")],
                [ConfluenceCandidate(1, "IDTST", "Capital Goods", 100.0, 5.0, 4.0, 1.0, 50.0, 2.0, 3.0, 0.5, 0.8, false, ["Stage2", "HighADR_InsideDay", "PEG_Delayed"], 3, 1, 90.0, AntiChaseFlags(0, false, false, nothing, false, nothing, false, false, "OK"), "FOCUS", "")],
                ConfluenceCandidate[], ConfluenceCandidate[], ThemeRank[], ThemeRank[],
            );
            sector_alerts = Dict(alerts[1].industry => alerts[1]),
        )
        @test occursin("ID,PEG,SECT>", String(b_id_rows[2][7]))

        # Self-healing Sheets HTTP retry helper (retries 429/5xx, never retries 400/403)
        @test JeffSunNSE._is_retryable_status(429) == true
        @test JeffSunNSE._is_retryable_status(503) == true
        @test JeffSunNSE._is_retryable_status(400) == false
        @test JeffSunNSE._is_retryable_status(403) == false
        calls = Ref(0)
        r_ok = JeffSunNSE._http_with_retry(() -> begin
            calls[] += 1
            calls[] == 1 ? HTTP.Response(503, "busy") : HTTP.Response(200, "ok")
        end; max_retries = 2, base_delay_s = 0.001)
        @test r_ok.status == 200 && calls[] == 2
        calls_400 = Ref(0)
        r_400 = JeffSunNSE._http_with_retry(() -> begin
            calls_400[] += 1
            HTTP.Response(400, "bad")
        end; max_retries = 2, base_delay_s = 0.001)
        @test r_400.status == 400 && calls_400[] == 1

        # Delta-only live_alerts.tsv formatter (09:45_ENTRY GO + 15:05_EXIT actionable cues, skips HOLD)
        q_go = QueueRow("ENGINERSIN", "GO (M30 ORH)", 10, 199.0, 198.0, 197.0, 205.0, "BUY 10", 1.8, 0.45, 201.0, 202.0, 200.5, 202.0, "09:45 IST")
        q_wait = QueueRow("BEL", "WAIT — RVOL", nothing, nothing, nothing, nothing, nothing, "", 0.9, 0.40, 300.0, 302.0, 301.0, 302.0, "09:45 IST")
        tsv_go = JeffSunNSE.format_live_alerts_tsv("09:45_ENTRY", Date(2027, 1, 1), [q_go, q_wait])
        @test occursin("GO\t2027-01-01\tENGINERSIN\tGO (M30 ORH)", tsv_go)
        @test !occursin("BEL", tsv_go)

        c_exit = ClosingWindowCue("TRENT.NS", 0, "15:05 CUT 50% — DAY-0 BELOW ENTRY", "below entry", 98.0, 99.0, 95.0, true, false)
        c_hold = ClosingWindowCue("HAL.NS", 1, "15:05 HOLD / TRAIL 10-DMA", "ok", 105.0, 100.0, 96.0, false, false)
        tsv_ex = JeffSunNSE.format_live_alerts_tsv("15:05_EXIT", Date(2027, 1, 1), QueueRow[], [c_exit, c_hold])
        @test occursin("EXIT\t2027-01-01\tTRENT\t15:05 CUT 50%", tsv_ex)
        @test !occursin("HAL", tsv_ex)
    end

    @testset "v5.1 Guide Modules (JS-RULE17-01), v5 Default & Read-Only Journal Parser" begin
        # 1. Default schema is now v5
        @test load_sheet_schema().version == load_sheet_schema("v5").version

        # 2. High Velocity Quality weekly fundamental screener (excludes Pharma)
        s_hv = make_stage2_series(260; start_px = 100.0, step_pct = 0.0020, spread_pct = 0.04, vol = 2_000_000.0)
        m_ok = compute_metrics("HVOK", "Capital Goods", s_hv)
        m_ph = compute_metrics("HVPH", "Pharmaceuticals", s_hv)
        fmap = Dict(
            "HVOK" => FundamentalsRecord("HVOK", "Industrials", "Capital Goods", 5000.0, 35.0, 22.0, 20.0, 28.0, 42.0, 62.0, 38.0, "screener.in", Date(2027, 1, 1)),
            "HVPH" => FundamentalsRecord("HVPH", "Healthcare", "Pharmaceuticals", 5000.0, 25.0, 24.0, 22.0, 30.0, 45.0, 60.0, 40.0, "screener.in", Date(2027, 1, 1)),
        )
        hv = JeffSunNSE.screen_high_velocity_quality([m_ok, m_ph], fmap, CFG)
        @test length(hv) == 1 && hv[1].symbol == "HVOK"

        # 3. Rotating 3-set watchlist + Back Watchlist + stale pruning (24 Sep 2026 FAQ)
        syms_rot = ["S$(i)" for i in 1:34]
        last_seen = Dict("OLD1" => Date(2026, 12, 10), "FRESH1" => Date(2026, 12, 28))
        rot = JeffSunNSE.assign_rotating_watchlists(syms_rot, last_seen, Date(2027, 1, 1); max_per_set = 10, max_stale_days = 10)
        @test length(rot.set_a) == 10 && length(rot.set_b) == 10 && length(rot.set_c) == 10
        @test length(rot.back_watchlist) == 4
        @test rot.pruned_stale == ["OLD1"]

        # 4. Focus gap-up & failed conventional breakout reclaim (16-17 Sep 2026 FAQ)
        g_ext = JeffSunNSE.evaluate_focus_gap_up("BEL.NS", 107.0, 100.0, 4.0)
        @test g_ext.verdict == "AVOID GAP CHASE"
        g_lod = JeffSunNSE.evaluate_focus_gap_up("BEL.NS", 104.0, 100.0, 4.0; lod_px = 101.0)
        @test g_lod.verdict == "PASS — WIDE LOD"
        g_nrm = JeffSunNSE.evaluate_focus_gap_up("BEL.NS", 101.5, 100.0, 4.0; lod_px = 100.5)
        @test g_nrm.verdict == "NORMAL"

        cl_fb = vcat(fill(100.0, 25), [102.0, 99.0, 99.5, 103.0])
        hi_fb = vcat(fill(101.0, 25), [103.0, 100.5, 100.5, 103.5])
        lo_fb = vcat(fill(99.0, 25), [99.5, 98.5, 98.5, 99.8])
        op_fb = vcat(fill(100.0, 25), [100.5, 100.0, 99.0, 100.2])
        s_fb = OHLCVSeries([Date(2026, 1, 1) + Day(i) for i in 1:length(cl_fb)], op_fb, hi_fb, lo_fb, cl_fb, fill(1_000_000.0, length(cl_fb)))
        @test JeffSunNSE.detect_failed_breakout_reclaim(s_fb; lookback = 20, max_days_since_fail = 3) == true

        # 5. JS-RULE17-01 Control & Restraint checklist gate
        rc_ok = JeffSunNSE.check_control_and_restraint(; nifty_ext_atr = 2.0, lod_pct_atr = 0.42, linearity_r2 = 0.78)
        @test rc_ok.allow_entry == true && rc_ok.caution_count == 0
        rc_veto = JeffSunNSE.check_control_and_restraint(; nifty_ext_atr = 6.5)
        @test rc_veto.allow_entry == false && any(r -> occursin("HARD", r), rc_veto.reasons_to_avoid)
        rc_caut = JeffSunNSE.check_control_and_restraint(; days_since_pivot = 2, nifty_up_streak = 5)
        @test rc_caut.allow_entry == false && rc_caut.caution_count == 2

        # 6. DP-Aware 1-Exit cue (ADR-0005)
        dp_small = JeffSunNSE.dp_exit_mode_cue(55_000.0, 0.0035)
        @test occursin("1-EXIT", dp_small.recommended_mode)
        @test dp_small.min_capital_for_3exit ≈ 131_486.0 atol = 5.0
        dp_big = JeffSunNSE.dp_exit_mode_cue(150_000.0, 0.0035)
        @test occursin("3-EXIT", dp_big.recommended_mode)

        # 7. Header-matched read-only Trade Journal open-position parser
        j_rows = Vector{Any}[
            Any["Meta banner"],
            Any["Entry Date", "Symbol", "Entry Price", "Current Stop", "Qty", "Status", "Exit Date", "Industry"],
            Any["2026-12-30", "ENGINERSIN.NS", "200.50", "195.0", "10", "OPEN", "", "Construction"],
            Any["2026-12-20", "BEL.NS", "300.00", "290.0", "5", "CLOSED", "2026-12-28", "Defence"],
            Any["2026-12-31", "TRENT", "6500", "6400", "2", "", "", "Retail"],
        ]
        parsed_open = JeffSunNSE.parse_open_journal_entries(j_rows)
        @test length(parsed_open) == 2
        @test parsed_open[1].symbol == "ENGINERSIN" && parsed_open[1].qty == 10
        @test parsed_open[2].symbol == "TRENT" && parsed_open[2].status == "OPEN"
    end

    @testset "v5.2 NSE Tick Rounding, Fee Parity, Daily-ATR VARS & Passive Telemetry" begin
        # 1. Exact 6-tier NSE Cash tick rounding boundaries (NSE/CMTR/67133 & NSE/CMTR/76441)
        @test JeffSunNSE.round_nse_tick(249.99) == 249.99
        @test JeffSunNSE.round_nse_tick(250.0) == 250.0
        @test JeffSunNSE.round_nse_tick(250.03) == 250.05
        @test JeffSunNSE.round_nse_tick(1000.0) == 1000.0
        @test JeffSunNSE.round_nse_tick(1000.06) == 1000.10
        @test JeffSunNSE.round_nse_tick(5000.0) == 5000.0
        @test JeffSunNSE.round_nse_tick(5000.25) == 5000.50
        @test JeffSunNSE.round_nse_tick(10000.0) == 10000.0
        @test JeffSunNSE.round_nse_tick(10000.60) == 10001.00
        @test JeffSunNSE.round_nse_tick(20000.0) == 20000.0
        @test JeffSunNSE.round_nse_tick(20000.01) == 20000.0
        @test JeffSunNSE.round_nse_tick(20003.0) == 20005.0

        # 2. NSE CM fee parity across active config & preserved v4.0.0 --legacy baseline
        @test CFG.charges.exchange_txn_pct == 0.0000307
        @test CFG.charges.round_trip_stat_pct == 0.00222481
        leg = load_config(LEGACY_CONFIG_PATH)
        @test leg.charges.exchange_txn_pct == 0.0000307
        @test leg.charges.round_trip_stat_pct == 0.00222481
        @test leg.rules.nifty_extension_pause_atr == 4.0
        @test dispatch_rule(leg, "Equity"; regime = "Selective").max_ext_50ma_atr == 3.5

        # 3. Daily-ATR rolling-sum VARS (TradingView / Chartink Atlas 10x parity) & IBD RS 1-99
        s_hi = make_stage2_series(260; start_px = 100.0, step_pct = 0.004, spread_pct = 0.025, vol = 2_000_000.0)
        s_lo = make_stage2_series(260; start_px = 100.0, step_pct = -0.002, spread_pct = 0.025, vol = 2_000_000.0)
        s_bm = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.001, spread_pct = 0.015, vol = 0.0)
        @test JeffSunNSE.vars_daily_atr(s_hi, s_bm; window = 21) > 0.0
        @test JeffSunNSE.vars_daily_atr(s_hi, s_bm; window = 50) > 0.0
        @test JeffSunNSE.vars_daily_atr(s_lo, s_bm; window = 50) < 0.0

        r_hi = JeffSunNSE.ibd_rs_raw(s_hi)
        r_lo = JeffSunNSE.ibd_rs_raw(s_lo)
        @test r_hi !== nothing && r_lo !== nothing && r_hi > r_lo
        ratings = JeffSunNSE.ibd_rs_ratings(Dict("HI" => r_hi, "LO" => r_lo))
        @test ratings["HI"] == 99 && ratings["LO"] == 1

        # 4. Passive evening telemetry columns exported cleanly with zero forbidden tokens
        @test all(col -> col in JeffSunNSE.SCAN_CANDIDATE_HEADERS, ("IBD_RS_99", "LoD_ATR", "VARS_D21", "VARS_D50"))
        ev_tel = analyse_evening([compute_metrics("TEL1", "Capital Goods", s_hi), compute_metrics("TEL2", "IT", s_bm)], Dict(CFG.benchmarks.nifty => s_bm), CFG)
        if !isempty(ev_tel.candidates)
            c0 = ev_tel.candidates[1]
            @test c0.ibd_rs_rating !== nothing && 1 <= c0.ibd_rs_rating <= 99
            @test c0.lod_atr_ratio !== nothing
            @test c0.vars_daily_21 !== nothing && c0.vars_daily_50 !== nothing
        end
    end

    @testset "PR #115 Public Guide Discovery Diff (Copyright-Safe & Paywall-Guarded)" begin
        sample_html = """
        <meta property="article:modified_time" content="2026-09-24T14:45:30Z" />
        <div class="available-content">
          <h2>Chapter 2. Charting</h2>
          <p>4 x ATR from 50-MA and 6-7 x ATR index caution. Also 10 x ATR compression. Trim at 7 ATR or hold for 8 weeks.</p>
          <p>Swing Data ADR% RVol PVol VARS https://www.tradingview.com/script/nbgyYwu1-Volatility-Adjusted-Relative-Strength-VARS-Histogram-Option/</p>
          <a href="https://x.com/jfsrev/status/1826136493452308698">X ref</a>
          <h2>Chapter 17. Paid Only</h2>
          <div class="paywall">
            <p>SECRET_PAYWALLED_TEXT_MUST_NEVER_BE_PARSED https://x.com/jfsrev/status/9999999999999999999</p>
          </div>
        </div>
        """
        sample_rss = "<rss><channel><item><link>https://jfsrev.substack.com/p/sample-post</link></item></channel></rss>"
        ext = JeffSunNSE.extract_public_guide_structure(sample_html, sample_rss)
        @test length(ext.chapters) == 1 && ext.chapters[1] == "Chapter 2. Charting"
        @test all(u -> !occursin("9999999999999999999", u), ext.x_status_urls)
        @test length(ext.x_status_urls) == 1
        @test any(u -> occursin("nbgyYwu1", u), ext.tradingview_urls)
        keys_found = Set(s.key for s in ext.signals)
        @test "ATR_EXT_STOCK_4X" in keys_found
        @test "ATR_EXT_INDEX_6_7X" in keys_found
        @test "VOL_MCAP_10PCT_SURGE" in keys_found
        @test any(x -> occursin("Chapter 17", x), ext.inaccessible_items)
        mktempdir() do td
            outp = joinpath(td, "RULE_DISCOVERY_DIFF.md")
            JeffSunNSE.write_rule_discovery_diff_md(outp, ext, Set(["JS-EXT-PROP", "JS-INDEX-PROP"]))
            md = read(outp, String)
            @test occursin("INACCESSIBLE", md)
            @test occursin("VOL_MCAP_10PCT_SURGE", md)
            @test !occursin("SECRET_PAYWALLED_TEXT", md)
        end
    end

    @testset "PR #118 Passive Sheet Telemetry, Weekly Review, eod_bars & Drive Skip Guard" begin
        # 1. Passive telemetry surfaced at Scan Candidates!AD5:AG without shifting A:AC
        s_hi = make_stage2_series(260; start_px = 100.0, step_pct = 0.004, spread_pct = 0.025, vol = 2_000_000.0)
        s_bm = make_stage2_series(260; start_px = 20_000.0, step_pct = 0.001, spread_pct = 0.015, vol = 0.0)
        ms = [compute_metrics("TELX", "Capital Goods", s_hi)]
        ev = analyse_evening(ms, Dict(CFG.benchmarks.nifty => s_bm), CFG)
        st = screen_all(ms, s_bm, CFG)
        cf = build_confluence_report(ms, s_bm, st, CFG)
        ups = build_evening_sheet_updates(ev, cf, ms, CFG; include_bucket_tab = true)
        hdr_u = filter(u -> u.first == "'Scan Candidates'!AD5:AG5", ups)
        @test length(hdr_u) == 1
        @test hdr_u[1].second[1] == Any["IBD_RS_99", "LoD_ATR", "VARS_D21", "VARS_D50"]
        if !isempty(ev.candidates)
            tel_u = filter(u -> startswith(u.first, "'Scan Candidates'!AD6:AG"), ups)
            @test length(tel_u) == 1
            @test length(tel_u[1].second) == length(ev.candidates)
            @test length(tel_u[1].second[1]) == 4
        end
        @test all(u -> !startswith(u.first, "'Focus & Watchlist'"), ups)

        # 2. Closed journal parser & weekly-review feedback metrics + gate progress
        rows = Vector{Any}[
            Any["Symbol", "Entry Date", "Trigger Price", "Entry Price", "Initial Stop", "Qty", "Exit Date", "Exit Price", "Status", "Industry"],
            Any["AAA", "2026-12-28", 100.0, 100.5, 95.0, 10, "2026-12-31", 115.0, "CLOSED", "Capital Goods"],
            Any["BBB", "2026-12-01", 200.0, 200.0, 190.0, 10, "2026-12-05", 192.0, "CLOSED", "IT"],
            Any["CCC", "2026-12-29", 300.0, 300.0, 285.0, 5, "", "", "OPEN", "Auto"],
        ]
        closed = JeffSunNSE.parse_closed_journal_entries(rows)
        @test length(closed) == 2
        @test closed[1][1].symbol == "AAA" && closed[1][2] == 100.0
        rep = JeffSunNSE.compute_weekly_review(closed, CFG; as_of = Date(2027, 1, 2), latest_breadth_pct = 54.3)
        @test rep.weekly.trades == 1 && rep.rolling.trades == 2
        @test rep.rolling.win_pct == 50.0
        @test rep.rolling.avg_slippage_pct !== nothing && rep.rolling.avg_slippage_pct > 0.0
        @test rep.gate_label == "Phase 0 (0→50)" && rep.trades_to_next_gate == 48
        ntfy = JeffSunNSE.format_weekly_review_ntfy(rep)
        @test occursin("Phase 0", ntfy) && !occursin("AAA", ntfy)
        md_chk = JeffSunNSE.format_weekly_review_checklist_md(rep)
        @test occursin("Weekend Review Checklist", md_chk) && occursin("v5.3.0", md_chk)

        # 3. Drive upload helper skips cleanly when unset & supports dry-run without network
        sk = JeffSunNSE.sync_file_to_drive("/nonexistent.md", ""; sa_json = "")
        @test sk.ok && sk.status == "SKIPPED"
        mktempdir() do td
            fp = joinpath(td, "sample.md")
            write(fp, "# hello\n")
            dr = JeffSunNSE.sync_file_to_drive(fp, "dummy_folder"; sa_json = "{\"client_email\":\"x@y\"}", dry_run = true)
            @test dr.ok && dr.status == "DRY_RUN"
            # 4. write_eod_bars_csv includes header + ^NSEI benchmark + survivor bars
            bp = JeffSunNSE.write_eod_bars_csv(joinpath(td, "eod_bars.csv"), Dict(CFG.benchmarks.nifty => s_bm), ms)
            btxt = read(bp, String)
            @test startswith(btxt, "Symbol,Date,Open,High,Low,Close,Volume")
            @test occursin("^NSEI,", btxt) && occursin("TELX,", btxt)
        end
    end

    @testset "PR #119 Focus Sheet Inputs, Signal_Log Archive, Dedup & Slippage Feedback" begin
        # 1. Header-matched read-only Focus & Watchlist parser respects real manual gates
        f_rows = Vector{Any}[
            Any["Symbol", "Chart Gate", "Earnings Checked", "Gap Resistance", "Industry", "Notes"],
            Any["ENGINERSIN.NS", "A-Rated (VCP+Linear)", "2026-12-30", "N", "Capital Goods", "Tight coil"],
            Any["TRENT", "B-Rated (Loose)", "2026-12-20", "Y", "Retail", "Skip gap"],
        ]
        f_items = JeffSunNSE.parse_focus_watchlist_rows(f_rows)
        @test length(f_items) == 2
        @test f_items[1].symbol == "ENGINERSIN" && f_items[1].gap_resistance == "N" && f_items[1].earnings_checked == Date(2026, 12, 30)
        @test f_items[2].symbol == "TRENT" && f_items[2].gap_resistance == "Y" && f_items[2].chart_gate == "B-Rated (Loose)"

        # 2. Signal_Log entry building, dedup keys, row formatting, and trigger lookup
        today_d = Date(2026, 12, 30)
        q_go = QueueRow("ENGINERSIN", "GO — KITE CNC", 10, 100.33, 99.67, 99.0, 105.0, "BUY 10", 1.85, 0.45, 101.2, 102.0, 101.0, 101.51, "2026-12-30 09:46 IST")
        q_wait = QueueRow("TRENT", "WAIT — RVOL < 1.5x", nothing, nothing, nothing, 99.0, nothing, "—", 0.9, 0.4, 100.0, 102.0, 101.0, nothing, "2026-12-30 09:46 IST")
        sigs = JeffSunNSE.build_signal_log_entries("09:45_ENTRY", today_d, "2026-12-30 09:46 IST", [q_go, q_wait]; nifty_ext = 2.4)
        @test length(sigs) == 1
        @test sigs[1].symbol == "ENGINERSIN" && sigs[1].trigger_orh == 101.0 && occursin("1-Exit 10-DMA", sigs[1].shadow_v6)

        row_mat = Vector{Any}[JeffSunNSE.SIGNAL_LOG_HEADERS, JeffSunNSE.format_signal_log_row(sigs[1])]
        @test length(row_mat[2]) == length(JeffSunNSE.SIGNAL_LOG_HEADERS)
        keys_s = JeffSunNSE.parse_signal_log_keys(row_mat)
        @test isempty(JeffSunNSE.filter_unseen_signals(sigs, keys_s))
        @test length(JeffSunNSE.filter_unseen_signals(sigs, Set{String}())) == 1

        trig_map = JeffSunNSE.parse_signal_log_triggers(row_mat)
        @test get(trig_map, ("ENGINERSIN", today_d), 0.0) == 101.0

        # 3. weekly-review falls back to Signal_Log Trigger_ORH when Trade Journal omits Trigger Price
        c_entry = JournalEntry(; entry_date = today_d, symbol = "ENGINERSIN", entry_price = 101.5, stop_price = 99.0, qty = 10, exit_date = Date(2027, 1, 2), exit_price = 110.0, status = "CLOSED", industry = "Capital Goods")
        rep = JeffSunNSE.compute_weekly_review([(c_entry, nothing)], CFG; as_of = Date(2027, 1, 2), signal_triggers = trig_map, signals_fired_7d = 1, signals_fired_all = 1)
        @test rep.rolling.avg_slippage_pct !== nothing
        @test isapprox(rep.rolling.avg_slippage_pct, (101.5 - 101.0) / 101.0 * 100.0; atol = 1e-6)
        @test rep.signals_fired_7d == 1 && rep.signals_fired_all == 1
        @test occursin("1 sig", JeffSunNSE.format_weekly_review_ntfy(rep))

        # 4. Canonical Atlas 10x-style Chartink clause enforces Stage-2 + ₹5 Cr turnover
        @test occursin("50000000", JeffSunNSE.ATLAS10X_CHARTINK_CLAUSE)
        @test occursin("sma( close , 200 )", JeffSunNSE.ATLAS10X_CHARTINK_CLAUSE)
    end

    @testset "normalize_ntfy_topic sanitization" begin
        @test JeffSunNSE.normalize_ntfy_topic("  my-topic_123\n") == "my-topic_123"
        @test JeffSunNSE.normalize_ntfy_topic("https://ntfy.sh/my-topic/") == "my-topic"
        @test JeffSunNSE.normalize_ntfy_topic("HTTP://NTFY.SH//my-topic/\r\n") == "my-topic"
        @test JeffSunNSE.normalize_ntfy_topic("   \n\t ") == ""
        @test JeffSunNSE.normalize_ntfy_topic("") == ""
    end

    @testset "nse_tracker.jl qualifies all non-exported public JeffSunNSE symbols" begin
        jtxt = read(joinpath(@__DIR__, "..", "src", "JeffSunNSE.jl"), String)
        ntxt = read(joinpath(@__DIR__, "..", "bin", "nse_tracker.jl"), String)
        m = match(r"(?s)public\s+(.*?)\n\n"m, jtxt)
        @test m !== nothing
        pub_syms = [strip(x) for x in split(replace(m.captures[1], r"#.*" => ""), r"[\s,]+") if !isempty(strip(x))]
        bad = String[]
        for s in pub_syms
            re = Regex("(?<![\\w.])" * s * "(?![\\w!])")
            for (ln, line) in enumerate(split(ntxt, "\n"))
                startswith(lstrip(line), "#") && continue
                occursin(re, line) && push!(bad, "line $ln: $s")
            end
        end
        @test isempty(bad)
    end
end



