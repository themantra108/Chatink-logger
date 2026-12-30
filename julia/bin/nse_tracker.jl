#!/usr/bin/env julia
"""
Modern CLI entry point for the Jeff Sun NSE Julia trading system.

Usage:
  julia --project=julia julia/bin/nse_tracker.jl info
  julia --project=julia julia/bin/nse_tracker.jl demo
  julia --project=julia julia/bin/nse_tracker.jl check-rules
  julia --project=julia julia/bin/nse_tracker.jl sizing-table
  julia --project=julia julia/bin/nse_tracker.jl movers [--limit N] [--exclude Healthcare,Pharma]
  julia --project=julia julia/bin/nse_tracker.jl routine
  julia --project=julia julia/bin/nse_tracker.jl evening [--out-dir DIR] [--limit N] [--exclude ...] [--max-ext X]
  julia --project=julia julia/bin/nse_tracker.jl live [--force]
  julia --project=julia -t auto julia/bin/nse_tracker.jl backtest [--out-dir DIR] [--limit N]
"""

using Dates
using JeffSunNSE
using Printf

function _synthetic_series(symbol::String, n::Int; start_px::Float64 = 100.0, drift::Float64 = 0.0022, vol_base::Float64 = 250_000.0, seed::Int = 1)::OHLCVSeries
    dates = Date[]
    d = Date(2025, 1, 1)
    while length(dates) < n
        dayofweek(d) < 6 && push!(dates, d)
        d += Day(1)
    end
    opn = Float64[]
    hi = Float64[]
    lo = Float64[]
    cl = Float64[]
    vol = Float64[]
    px = start_px
    for i in 1:n
        wave = 0.004 * sin(i * 0.27 + seed)
        next_px = px * (1.0 + drift + wave)
        spread = next_px * 0.022
        o = px * (1.0 + 0.001 * cos(i * 0.5 + seed))
        h = max(o, next_px) + spread
        l = min(o, next_px) - spread
        push!(opn, o)
        push!(hi, h)
        push!(lo, l)
        push!(cl, next_px)
        push!(vol, vol_base * (1.0 + 0.25 * abs(sin(i * 0.33 + seed))))
        px = next_px
    end
    return OHLCVSeries(dates, opn, hi, lo, cl, vol)
end

function _cmd_info(cfg::TrackerConfig)
    uni = load_universe()
    eq = dispatch_rule(cfg, "Equity")
    excl = isempty(cfg.evening.exclude_industries) ? "none" : join(cfg.evening.exclude_industries, ", ")
    println("Jeff Sun NSE Trading System — Julia $(VERSION)")
    println("  Version:        $(cfg.version)")
    println("  Active regime:  $(cfg.rules.active_regime)")
    println("  Session (IST):  $(cfg.session.open)–$(cfg.session.close) (ORH ready $(cfg.session.orh_ready))")
    println("  Risk / trade:   $(round(cfg.rules.risk_pct[cfg.rules.active_regime] * 100; digits = 2))% | LoD cap: $(round(cfg.rules.lod_cap_atr * 100; digits = 0))% ATR (strict $(round(cfg.rules.lod_cap_atr_strict * 100; digits = 0))%) | Max pos: $(round(cfg.rules.max_single_pos_pct * 100; digits = 0))%")
    println("  Max entries/d:  $(cfg.rules.max_new_entries_per_session) | RVOL gate: $(cfg.rules.min_rvol)x ($(cfg.rules.rvol_lookback)D lookback, 50% PVol haircut)")
    println("  Stock ext cap:  $(eq.max_ext_50ma_atr)x ATR | Nifty pause: >$(cfg.rules.nifty_extension_pause_atr)x ATR | Gap caution: >$(round(cfg.rules.nifty_gap_caution * 100; digits = 1))%")
    println("  Excl. sectors:  $(excl)")
    println("  Universe:       $(length(uni)) symbols loaded from config/nifty500.csv")
    println("  Threads:        $(Threads.nthreads())")
    println("  Holidays (2027): $(length(cfg.holidays)) listed")
end

function _cmd_demo(cfg::TrackerConfig)
    println("=== Jeff Sun NSE Julia Demo (Offline Synthetic Data) ===")
    nifty = _synthetic_series("^NSEI", 300; start_px = 22_000.0, drift = 0.0005, vol_base = 0.0, seed = 9)
    s1 = _synthetic_series("ENGINERSIN", 300; start_px = 180.0, drift = 0.0020, vol_base = 1_500_000.0, seed = 1)
    s2 = _synthetic_series("DATAPATTNS", 300; start_px = 2_100.0, drift = 0.0018, vol_base = 220_000.0, seed = 2)
    s3 = _synthetic_series("AEGISLOG", 300; start_px = 520.0, drift = 0.0016, vol_base = 500_000.0, seed = 3)
    ew = _synthetic_series("EQUAL50ADD", 300; start_px = 120.0, drift = 0.0007, vol_base = 50_000.0, seed = 4)
    nb = _synthetic_series("NIFTYBEES", 300; start_px = 250.0, drift = 0.0005, vol_base = 200_000.0, seed = 5)

    metrics = [
        compute_metrics("ENGINERSIN", "Capital Goods", s1),
        compute_metrics("DATAPATTNS", "Capital Goods", s2),
        compute_metrics("AEGISLOG", "Oil Gas & Consumable Fuels", s3),
    ]
    benches = Dict(
        cfg.benchmarks.nifty => nifty,
        cfg.benchmarks.equal_weight => ew,
        cfg.benchmarks.niftybees => nb,
    )
    ev = analyse_evening(metrics, benches, cfg)
    println("\n[Evening Market Diary]")
    println("  As-of: $(ev.as_of) | Breadth >20D: $(ev.pct20)% | >50D: $(ev.pct50)% | >200D: $(ev.pct200)%")
    println("  52W NH/NL: $(ev.nh_52w)/$(ev.nl_52w) | EW/BeES: $(ev.ew_ratio) | Nifty up streak: $(ev.nifty_streak)")
    println("  Candidates passing Stage 2 + ADR + Liq + Ext: $(length(ev.candidates))")
    for c in ev.candidates
        @printf("    #%d %-12s Close=₹%.2f ADR=%.2f%% Ext=%.2fx RS1M=%.2f%% R84=%s R90=%s R85=[%s]\n",
            c.rank, c.symbol, c.close, c.adr20_pct, c.ext_50ma_atr,
            c.rs_1m_vs_nifty === nothing ? 0.0 : c.rs_1m_vs_nifty,
            c.screens.r84, c.screens.r90, c.screens.r85)
    end

    today_d = Date(2026, 12, 30)
    now_d = DateTime(today_d, Time(9, 55))
    one_r = cfg.rules.capital_inr * cfg.rules.risk_pct[cfg.rules.active_regime]
    max_pos = cfg.rules.capital_inr * cfg.rules.max_single_pos_pct
    ctx = QueueContext(today = today_d, now_ist = now_d, holidays = cfg.holidays, one_r = one_r, max_pos_inr = max_pos)
    focus = [FocusItem("ENGINERSIN"; industry = "Capital Goods", earnings_checked = today_d)]
    lq = LiveQuote(
        "ENGINERSIN", "Equity", "FOCUS READY", true, 1.8, 4.2, 8.5, -2.0,
        201.5, 42.0, 198.0, 192.0, 165.0, 199.0, true, true, true, 7.5, 2.0,
        203.0, 198.5, 900_000.0, 500_000.0, 2.1,
        M30Result(ok = true, orh = 201.0, orl = 198.5, close = 200.5, volume = 400_000.0),
    )
    rows = build_queue(focus, [lq], cfg, ctx)
    println("\n[9:45 M30 ORH Execution Queue]")
    for r in rows
        println("  $(r.symbol): $(r.verdict)")
        println("    $(r.kite_order)")
    end

    pos = JournalEntry(entry_date = today_d - Day(3), symbol = "ENGINERSIN", entry_price = 196.0, stop_price = 192.0, qty = 40, industry = "Capital Goods")
    cue = cue_for_entry(pos, lq, today_d, cfg.holidays, cfg)
    println("\n[Journal Exit Cue]")
    println("  $(cue.symbol) (held $(cue.days_held)d): $(cue.cue) | T3=₹$(round(cue.t3_target; digits=2)) | Trail10=₹$(round(cue.trail_10dma; digits=2))")

    histories = Dict("ENGINERSIN" => s1, "DATAPATTNS" => s2, "AEGISLOG" => s3)
    industries = Dict("ENGINERSIN" => "Capital Goods", "DATAPATTNS" => "Capital Goods", "AEGISLOG" => "Healthcare")
    sw = sweep(histories, nifty, cfg; start_date = Date(2025, 1, 1))
    println("\n[Multi-threaded Backtest Sweep ($(Threads.nthreads()) thread(s), $(length(sw)) combos)]")
    default_row = first(filter(x -> x.live_default, sw))
    @printf("  Live default (stall=%dd/%.2fR, gap=%.1f%%, cap=%.1fx): %d trades, WR=%.1f%%, Net=₹%.2f, AvgR=%.3f\n",
        default_row.stall_days, default_row.stall_r, default_row.gap_caution * 100, default_row.nifty_ext_cap,
        default_row.trades, default_row.win_rate * 100, default_row.net_pnl, default_row.avg_r)

    comp = compare_proposed_rules(histories, nifty, cfg; industries = industries, start_date = Date(2025, 1, 1))
    println("\n[Proposal Comparison — v4.0.0 Defaults vs Original Guide Proposals]")
    for row in comp
        @printf("  %-34s trades=%-3d WR=%5.1f%% Net=₹%8.2f AvgR=%.3f\n",
            row.label, row.trades, row.win_rate * 100, row.net_pnl, row.avg_r)
    end

    movers = screen_strongest_movers(metrics, cfg)
    println("\n[Strongest Movers Weekly Screeners (1W>20%, 1M>30%, 3M>50%, 6M>100%)]")
    println("  1W: $(length(movers.movers_1w)) | 1M: $(length(movers.movers_1m)) | 3M: $(length(movers.movers_3m)) | 6M: $(length(movers.movers_6m)) | Multi: $(length(movers.multi_bucket))")

    dd = check_two_week_drawdown_guard(-260.0, 500.0; one_r = one_r)
    println("\n[2-Week Gain Drawdown Guard]")
    println("  $(dd.status): $(dd.message)")

    idx_ext = classify_index_extension(2.4, cfg)
    println("\n[Index Extension Read]")
    println("  $(idx_ext.zone) ($(idx_ext.nifty_ext_atr)x ATR): $(idx_ext.note)")

    rt = build_post_market_routine(nifty, cfg)
    println("\n[Post-Market Routine: $(rt.session_type) ($(rt.nifty_change_pct)%)]")
    println("  $(rt.focus_note)")
end

function _parse_flag(args::Vector{String}, flag::String, default)
    idx = findfirst(==(flag), args)
    (idx === nothing || idx == length(args)) && return default
    return args[idx + 1]
end

function _parse_csv_list(raw::AbstractString)::Vector{String}
    isempty(strip(raw)) && return String[]
    return [strip(x) for x in split(raw, ',') if !isempty(strip(x))]
end

function _cmd_sizing_table(cfg::TrackerConfig)
    rows = build_sizing_table(cfg)
    active = cfg.rules.active_regime
    risk_pct = cfg.rules.risk_pct[active]
    println("=== Capital-by-ADR% Sizing Reference Table (₹$(round(Int, cfg.rules.capital_inr)) | $(active) $(round(risk_pct * 100; digits=2))% risk | $(round(Int, cfg.rules.max_single_pos_pct * 100))% cap) ===")
    @printf("  %-6s %-6s %-8s %-12s %-12s %-8s %s\n", "ADR%", "LoD", "Stop%", "ByRisk(₹)", "Capped(₹)", "Pos%", "Binding")
    for r in rows
        @printf("  %-6.1f %-6s %-8.2f %-12.0f %-12.0f %-8.1f %s\n",
            r.adr_pct, @sprintf("%.0f%%", r.lod_frac * 100), r.stop_dist_pct,
            r.notional_by_risk_inr, r.capped_notional_inr, r.position_pct_of_capital, r.binding_constraint)
    end
end

function _cmd_movers(cfg::TrackerConfig, args::Vector{String})
    limit = parse(Int, _parse_flag(args, "--limit", "100"))
    excl = _parse_csv_list(_parse_flag(args, "--exclude", ""))
    uni = load_universe()
    subset = uni[1:min(limit, length(uni))]
    println("Scanning $(length(subset)) NSE stocks for Strongest Movers...")
    metrics = StockMetrics[]
    for entry in subset
        try
            push!(metrics, compute_metrics(entry.symbol, entry.industry, fetch_daily(entry.symbol, "9mo")))
        catch
        end
    end
    rep = screen_strongest_movers(metrics, cfg; exclude_industries = excl)
    println("1W>20%: $(length(rep.movers_1w)) | 1M>30%: $(length(rep.movers_1m)) | 3M>50%: $(length(rep.movers_3m)) | 6M>100%: $(length(rep.movers_6m)) | Multi: $(length(rep.multi_bucket))")
    for row in rep.multi_bucket[1:min(15, end)]
        @printf("  %-12s %-20s Liq=₹%.1fCr ADR=%.1f%% Buckets=%s\n",
            row.symbol, first(row.industry, 20), row.avg_to_cr, row.adr20_pct, join(row.buckets_hit, ","))
    end
end

function _cmd_routine(cfg::TrackerConfig)
    nifty = try
        fetch_daily(cfg.benchmarks.nifty, "6mo")
    catch
        nothing
    end
    if nifty === nothing
        println("Could not fetch live Nifty 50 data; showing checklist template.")
        dates = [Date(2026, 12, 29), Date(2026, 12, 30)]
        nifty = OHLCVSeries(dates, [22000.0, 22000.0], [22050.0, 22050.0], [21950.0, 21950.0], [22000.0, 22000.0], [0.0, 0.0])
    end
    rt = build_post_market_routine(nifty, cfg)
    println("=== Post-Market Routine: $(rt.session_type) ===")
    println("  $(rt.focus_note)")
    println("\nChecklist:")
    for (i, step) in enumerate(rt.checklist)
        println("  $(i). $(step)")
    end
    println("\nStalk -> Focus Promotion Gates:")
    for g in rt.stalk_to_focus_gates
        println("  - $(g)")
    end
end

function _cmd_evening(cfg::TrackerConfig, args::Vector{String})
    out_dir = _parse_flag(args, "--out-dir", joinpath(REPO_ROOT, "julia", "out"))
    limit = parse(Int, _parse_flag(args, "--limit", "500"))
    excl = _parse_csv_list(_parse_flag(args, "--exclude", ""))
    max_ext_raw = _parse_flag(args, "--max-ext", "")
    max_ext_override = isempty(max_ext_raw) ? nothing : parse(Float64, max_ext_raw)
    uni = load_universe()
    subset = uni[1:min(limit, length(uni))]
    println("Fetching $(length(subset)) NSE daily histories from Yahoo Finance...")
    benches = Dict{String, OHLCVSeries}()
    for key in (cfg.benchmarks.nifty, cfg.benchmarks.equal_weight, cfg.benchmarks.niftybees)
        try
            benches[key] = fetch_daily(key, cfg.evening.yahoo_range)
        catch err
            @warn "Benchmark fetch failed" key err
        end
    end
    metrics = StockMetrics[]
    failed = Tuple{String, String}[]
    for entry in subset
        try
            push!(metrics, compute_metrics(entry.symbol, entry.industry, fetch_daily(entry.symbol, cfg.evening.yahoo_range)))
        catch err
            push!(failed, (entry.symbol, first(sprint(showerror, err), 80)))
        end
    end
    res = analyse_evening(
        metrics, benches, cfg;
        failed = failed, universe_n = length(subset),
        exclude_industries = excl, max_ext_override = max_ext_override,
    )
    p_cand = write_scan_candidates_csv(joinpath(out_dir, "scan_candidates.csv"), res)
    p_diary = write_market_diary_csv(joinpath(out_dir, "market_diary.csv"), res)
    write_compute_status_csv(joinpath(out_dir, "compute_status.csv"), "evening", isempty(failed) ? "OK" : "PARTIAL", res.notes)
    println("Saved: $(p_cand), $(p_diary)")
    println(res.notes)
end

function _cmd_live(cfg::TrackerConfig, args::Vector{String})
    force = "--force" in args
    payload = build_live_payload(
        cfg,
        cfg.scanner_symbols;
        daily_fetcher = sym -> fetch_daily(sym, "15mo"),
        intraday_fetcher = sym -> fetch_intraday(sym),
        m30_fetcher = sym -> fetch_m30(sym),
        force = force,
    )
    println("Status: $(payload.status) — $(payload.reason) ($(payload.run_ist))")
    println(payload.delay_label)
    for q in payload.scanner
        @printf("  %-12s %-12s LTP=%s PVol=%s M30=%s\n",
            q.symbol, q.tier,
            q.ltp === nothing ? "—" : @sprintf("₹%.2f", q.ltp),
            q.pvol === nothing ? "—" : @sprintf("%.2fx", q.pvol),
            q.m30.ok ? @sprintf("₹%.2f", q.m30.orh) : "proxy")
    end
end

function _cmd_backtest(cfg::TrackerConfig, args::Vector{String})
    out_dir = _parse_flag(args, "--out-dir", joinpath(REPO_ROOT, "julia", "out", "backtests"))
    limit = parse(Int, _parse_flag(args, "--limit", "50"))
    uni = load_universe()
    subset = uni[1:min(limit, length(uni))]
    println("Running backtest sweep over $(length(subset)) symbols on $(Threads.nthreads()) thread(s)...")
    nifty = fetch_daily(cfg.benchmarks.nifty, "5y")
    histories = Dict{String, OHLCVSeries}()
    for entry in subset
        try
            histories[entry.symbol] = fetch_daily(entry.symbol, "5y")
        catch
        end
    end
    rows = sweep(histories, nifty, cfg; start_date = Date(2021, 1, 1))
    paths = write_backtest_reports(rows, out_dir; symbol_count = length(histories))
    println("Saved report: $(paths.md)")
end

function main(args::Vector{String})
    clean = copy(args)
    cfg_path = DEFAULT_CONFIG_PATH
    if (lidx = findfirst(==("--legacy"), clean)) !== nothing
        cfg_path = LEGACY_CONFIG_PATH
        deleteat!(clean, lidx)
    end
    if (cidx = findfirst(==("--config"), clean)) !== nothing && cidx < length(clean)
        cfg_path = clean[cidx + 1]
        deleteat!(clean, cidx:(cidx + 1))
    end
    cfg = load_config(cfg_path)
    cmd = isempty(clean) ? "info" : clean[1]
    rest = length(clean) > 1 ? clean[2:end] : String[]
    if cmd == "info"
        _cmd_info(cfg)
    elseif cmd == "demo"
        _cmd_demo(cfg)
    elseif cmd == "check-rules"
        include(joinpath(REPO_ROOT, "julia", "tools", "guide_coverage.jl"))
    elseif cmd == "sizing-table"
        _cmd_sizing_table(cfg)
    elseif cmd == "movers"
        _cmd_movers(cfg, rest)
    elseif cmd == "routine"
        _cmd_routine(cfg)
    elseif cmd == "evening"
        _cmd_evening(cfg, rest)
    elseif cmd == "live"
        _cmd_live(cfg, rest)
    elseif cmd == "backtest"
        _cmd_backtest(cfg, rest)
    else
        println(stderr, "Unknown command: $(cmd)")
        println(stderr, "Commands: info | demo | check-rules | sizing-table | movers | routine | evening | live | backtest")
        println(stderr, "Flags:    --legacy (use config/tracker.json) | --config PATH")
        exit(2)
    end
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
