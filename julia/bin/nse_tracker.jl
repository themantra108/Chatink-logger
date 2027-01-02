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
    if isfile(DEFAULT_INDIA_UNIVERSE_PATH)
        ir = load_india_universe(DEFAULT_INDIA_UNIVERSE_PATH)
        n_nse = count(r -> r.active_flag && r.exchange == "NSE", ir)
        n_bse = count(r -> r.active_flag && r.exchange == "BSE", ir)
        println("  Universe:       $(n_nse + n_bse) active (NSE=$(n_nse) .NS, BSE-only=$(n_bse) .BO) from config/india_universe.csv")
    else
        println("  Universe:       $(length(uni)) symbols loaded from config/nifty500.csv")
    end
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

function _load_earnings_map(path::AbstractString)::Dict{String, Date}
    out = Dict{String, Date}()
    (isempty(strip(path)) || !isfile(path)) && return out
    return out
end

function _cmd_universe_sync(cfg::TrackerConfig, args::Vector{String})
    out_path = _parse_flag(args, "--out", DEFAULT_INDIA_UNIVERSE_PATH)
    ipo_out = _parse_flag(args, "--ipo-out", joinpath(REPO_ROOT, "julia", "out", "ipo_stalk.csv"))
    res = sync_india_universe(; out_path = out_path)
    d = res.diff
    println("=== All-India (NSE + BSE) Universe Sync ===")
    println("  NSE Bhavcopy: $(res.nse_bhav_date) | BSE Bhavcopy: $(res.bse_bhav_date)")
    println("  Active NSE (.NS): $(res.nse_count) | BSE-only (.BO): $(res.bse_only_count) | Retired: $(res.retired_count)")
    println("  Added: $(length(d.added)) | Delisted: $(length(d.delisted)) | Recent IPOs (<=180d): $(length(d.ipos_180d))")
    save_india_universe(ipo_out, d.ipos_180d)
    println("  Saved master: $(out_path)")
    println("  Saved IPO Stalk: $(ipo_out)")
end

function _cmd_evening(cfg::TrackerConfig, args::Vector{String})
    out_dir = _parse_flag(args, "--out-dir", joinpath(REPO_ROOT, "julia", "out"))
    all_india = "--all-india" in args
    limit_raw = _parse_flag(args, "--limit", all_india ? "0" : "500")
    limit = parse(Int, limit_raw)
    conc = parse(Int, _parse_flag(args, "--concurrency", "10"))
    excl = _parse_csv_list(_parse_flag(args, "--exclude", ""))
    excl_final = isempty(excl) ? cfg.evening.exclude_industries : excl
    max_ext_raw = _parse_flag(args, "--max-ext", "")
    max_ext_override = isempty(max_ext_raw) ? nothing : parse(Float64, max_ext_raw)
    sync_sheets = "--sync-sheets" in args
    dry_run_sheets = "--dry-run-sheets" in args
    use_cache = !("--no-cache" in args)
    cache_path = _parse_flag(args, "--cache", joinpath(out_dir, "ohlcv_cache.csv"))
    fund_cache_path = _parse_flag(args, "--fundamentals-cache", DEFAULT_FUNDAMENTALS_CACHE_PATH)
    run_enrich = !("--no-enrich" in args)
    run_chartink = "--chartink" in args
    provider_statuses = ProviderStatus[]

    total_master = 0
    india_rows = IndiaUniverseRow[]
    if all_india && ("--sync-universe" in args)
        ipo_out = _parse_flag(args, "--ipo-out", joinpath(out_dir, "ipo_stalk.csv"))
        try
            mkpath(out_dir)
            ures = sync_india_universe(; out_path = DEFAULT_INDIA_UNIVERSE_PATH)
            save_india_universe(ipo_out, ures.diff.ipos_180d)
            println("Universe sync: NSE=$(ures.nse_count) BSE-only=$(ures.bse_only_count) retired=$(ures.retired_count) IPO<=180d=$(length(ures.diff.ipos_180d))")
        catch err
            @warn "universe-sync failed; falling back to existing master" err
        end
    end
    subset = if all_india && isfile(DEFAULT_INDIA_UNIVERSE_PATH)
        india_rows = load_india_universe(DEFAULT_INDIA_UNIVERSE_PATH)
        total_master = count(r -> r.active_flag, india_rows)
        eq_rule = dispatch_rule(cfg, "Equity")
        # Stage 1: fast Bhavcopy turnover & price pre-filter (generous floor keeps borderline 20D-avg survivors + ETFs + recent IPOs)
        always_keep = Set{String}(union(cfg.scanner_symbols, cfg.sector_etfs))
        s1_floor = max(2.0, eq_rule.min_liq_cr * 0.4)
        survivors = stage1_bhavcopy_filter(india_rows; min_liq_cr = s1_floor, min_price = 10.0, always_keep = always_keep)
        println("Stage 1 Bhavcopy funnel: $(total_master) active NSE+BSE -> $(length(survivors)) liquid survivors (floor >= ₹$(s1_floor) Cr, close >= ₹10)")
        to_universe_entries(survivors)
    else
        uni = load_universe()
        total_master = length(uni)
        uni
    end
    if limit > 0 && limit < length(subset)
        subset = subset[1:limit]
    end
    println("Fetching $(length(subset)) daily histories concurrently (max_concurrency=$(conc), master=$(total_master), cache=$(use_cache))...")
    benches = Dict{String, DailyOHLCV}()
    for key in (cfg.benchmarks.nifty, cfg.benchmarks.equal_weight, cfg.benchmarks.niftybees)
        try
            benches[key] = fetch_daily(key, cfg.evening.yahoo_range)
        catch err
            @warn "Benchmark fetch failed" key err
        end
    end

    t_fetch = time_ns()
    local metrics, failed
    if use_cache
        ohlcv_cache = load_ohlcv_cache(cache_path)
        inc_res = fetch_daily_incremental(subset, ohlcv_cache; full_range = cfg.evening.yahoo_range, max_concurrency = conc)
        metrics = inc_res.metrics
        failed = inc_res.failed
        save_ohlcv_cache(cache_path, ohlcv_cache)
        fetch_ms = round(Int, (time_ns() - t_fetch) / 1e6)
        println("OHLCV cache: warm_inc=$(inc_res.incremental_n) cold_full=$(inc_res.full_n) split_resets=$(inc_res.split_resets) ($(round(fetch_ms / 1000; digits=1))s)")
        push!(provider_statuses, ProviderStatus("YahooFinance", isempty(failed) ? "OK" : "PARTIAL", fetch_ms, length(metrics), "inc=$(inc_res.incremental_n) full=$(inc_res.full_n) fail=$(length(failed))"))
    else
        batch = fetch_daily_batch(subset; range_str = cfg.evening.yahoo_range, max_concurrency = conc)
        metrics = batch.metrics
        failed = batch.failed
        fetch_ms = round(Int, (time_ns() - t_fetch) / 1e6)
        push!(provider_statuses, ProviderStatus("YahooFinance", isempty(failed) ? "OK" : "PARTIAL", fetch_ms, length(metrics), "full=$(length(metrics)) fail=$(length(failed))"))
    end
    nifty = get(benches, cfg.benchmarks.nifty, nothing)

    # Cross-verify Yahoo Finance closes against official NSE/BSE UDiFF Bhavcopy closes
    if !isempty(india_rows) && !isempty(metrics)
        ver = verify_bhavcopy_vs_yahoo(india_rows, metrics)
        push!(provider_statuses, ver.status)
        println("Bhavcopy vs Yahoo verify: $(ver.status.status) — $(ver.status.note)")
    end

    # Fail-soft Chartink server-side shortlist cross-check (optional via --chartink)
    if run_chartink
        ck = fetch_data(ChartinkSource(), JeffSunNSE.ATLAS10X_CHARTINK_CLAUSE)
        push!(provider_statuses, ck.status)
        println("Chartink cross-check: $(ck.status.status) — $(ck.status.note) ($(ck.status.items) hits)")
    end

    # Initial screen + confluence so Screener.in enrichment prioritizes real Focus/EP/Stalk/scanner names first
    res = analyse_evening(
        metrics, benches, cfg;
        failed = failed, universe_n = length(subset),
        exclude_industries = excl_final, max_ext_override = max_ext_override,
    )
    suite = screen_all(metrics, nifty, cfg; exclude_industries = excl_final)
    conf = build_confluence_report(metrics, nifty, suite, cfg; earnings_map = Dict{String, Date}())

    # Fail-soft Screener.in fundamentals & industry backfill for unclassified Focus/EP/Stalk/scanner + liquidity leaders
    if run_enrich && !isempty(metrics)
        priority_syms = vcat(
            cfg.scanner_symbols,
            [c.symbol for c in conf.focus],
            [c.symbol for c in conf.episodic_pivots[1:min(20, end)]],
            [c.symbol for c in conf.stalking[1:min(40, end)]],
            [m.symbol for m in sort(metrics; by = x -> -(x.avg_to_cr === nothing ? 0.0 : x.avg_to_cr))[1:min(25, end)]],
        )
        unclass_all = Set([uppercase(replace(strip(m.symbol), r"\.(NS|BO)$" => "")) for m in metrics if isempty(strip(m.industry)) || lowercase(strip(m.industry)) == "unclassified"])
        unclass_priority = [s for s in unique([uppercase(replace(strip(x), r"\.(NS|BO)$" => "")) for x in priority_syms]) if s in unclass_all]
        enrich_targets = unique(vcat(unclass_priority, [uppercase(replace(strip(x), r"\.(NS|BO)$" => "")) for x in priority_syms]))
        enr = enrich_fundamentals_batch(enrich_targets; cache_path = fund_cache_path, max_fetch = 45, sleep_sec = 0.2)
        push!(provider_statuses, enr.status)
        canslim_hi = count(r -> r.sales_yoy_pct !== nothing && r.sales_yoy_pct >= 25.0 && r.eps_yoy_pct !== nothing && r.eps_yoy_pct >= 25.0, values(enr.records))
        println("Screener.in enrichment: $(enr.status.status) — $(enr.status.note) (unclass_prio=$(length(unclass_priority)), Sales&EPS>=25%=$(canslim_hi))")
        # Backfill exact industries into in-memory metrics (triggers accurate Pharma/Healthcare exclusion + clean Watchlist_Feed!)
        updated_n = 0
        for i in eachindex(metrics)
            m = metrics[i]
            base_sym = uppercase(replace(strip(m.symbol), r"\.(NS|BO)$" => ""))
            rec = get(enr.records, base_sym, nothing)
            if rec !== nothing && !isempty(rec.industry) && (isempty(strip(m.industry)) || lowercase(strip(m.industry)) == "unclassified")
                metrics[i] = compute_metrics(m.symbol, rec.industry, m.history)
                updated_n += 1
            end
        end
        if updated_n > 0
            println("Backfilled $(updated_n) previously Unclassified industry label(s) from Screener.in cache; re-running confluence")
            res = analyse_evening(
                metrics, benches, cfg;
                failed = failed, universe_n = length(subset),
                exclude_industries = excl_final, max_ext_override = max_ext_override,
            )
            suite = screen_all(metrics, nifty, cfg; exclude_industries = excl_final)
            conf = build_confluence_report(metrics, nifty, suite, cfg; earnings_map = Dict{String, Date}())
        end
    end

    p_cand = write_scan_candidates_csv(joinpath(out_dir, "scan_candidates.csv"), res)
    p_diary = write_market_diary_csv(joinpath(out_dir, "market_diary.csv"), res)
    p_suite = write_screener_suite_csv(joinpath(out_dir, "screener_suite.csv"), suite)
    p_conf = write_confluence_csv(joinpath(out_dir, "confluence_candidates.csv"), conf)
    p_bkt = write_watchlist_buckets_csv(joinpath(out_dir, "watchlist_buckets.csv"), conf)
    p_thm = write_themes_csv(joinpath(out_dir, "themes_rs.csv"), conf)
    p_eod = write_eod_cache_csv(joinpath(out_dir, "eod_cache.csv"), metrics)
    p_bars = JeffSunNSE.write_eod_bars_csv(joinpath(out_dir, "eod_bars.csv"), benches, metrics)
    write_compute_status_csv(joinpath(out_dir, "compute_status.csv"), "evening", isempty(failed) ? "OK" : "PARTIAL", res.notes)

    println("Saved CSVs: $(p_cand), $(p_diary), $(p_suite), $(p_conf), $(p_bkt), $(p_thm), $(p_eod), $(p_bars)")
    println("Buckets: Focus=$(length(conf.focus))/5 | Stalking=$(length(conf.stalking)) | EP=$(length(conf.episodic_pivots)) | TopThemes=$(length(conf.top_themes))")
    println(res.notes)

    if sync_sheets || dry_run_sheets
        schema_ver = _parse_flag(args, "--schema", "v5")
        schema = load_sheet_schema(schema_ver)
        ind_map = load_industry_map(; fundamentals_cache_path = fund_cache_path)

        bucket_tab = String(schema.ranges["watchlist_buckets_tab"])
        use_bucket_tab = dry_run_sheets
        if sync_sheets && !dry_run_sheets && !isempty(strip(get(ENV, "GCP_SERVICE_ACCOUNT", ""))) && !isempty(strip(get(ENV, "TRACKER_SHEET_ID", "")))
            try
                tok = fetch_sheets_access_token(ENV["GCP_SERVICE_ACCOUNT"])
                created = ensure_sheet_tab!(tok, strip(ENV["TRACKER_SHEET_ID"]), bucket_tab; rows = 100, cols = 24)
                created && println("Created dedicated tab: $(bucket_tab)")
                JeffSunNSE.ensure_sheet_columns!(tok, strip(ENV["TRACKER_SHEET_ID"]), "Scan Candidates", 33)
                use_bucket_tab = true
            catch err
                @warn "Could not ensure $(bucket_tab) tab / Scan Candidates cols; syncing core tabs only" err
            end
        end
        updates = build_evening_sheet_updates(
            res, conf, metrics, cfg;
            provider_statuses = provider_statuses,
            include_bucket_tab = use_bucket_tab,
            industry_map = ind_map,
            schema = schema,
        )
        sr = sync_to_google_sheets(updates; dry_run = dry_run_sheets)
        println("Google Sheets sync ($(schema.version)): $(sr.status) — $(sr.message)")
        if sr.status == "SYNCED"
            tok = fetch_sheets_access_token(ENV["GCP_SERVICE_ACCOUNT"])
            src_label = isempty(india_rows) ?
                "Yahoo EOD concurrent (n=$(res.valid_n)/$(res.universe_n))" :
                "All-India NSE+BSE Bhavcopy + Yahoo (n=$(res.valid_n)/$(res.universe_n))"
            appended = append_market_diary_if_new(tok, strip(ENV["TRACKER_SHEET_ID"]), res; breadth_source = src_label, schema = schema)
            println("Market Diary row appended (false = refreshed Col A serial + I:K in place): $(appended)")
            filled = backfill_focus_industries!(tok, strip(ENV["TRACKER_SHEET_ID"]), ind_map)
            filled > 0 && println("Backfilled $(filled) blank Industry cell(s) on Focus & Watchlist")
        end
    end
end

function _cmd_live(cfg::TrackerConfig, args::Vector{String})
    force = "--force" in args
    out_dir = _parse_flag(args, "--out-dir", joinpath(REPO_ROOT, "julia", "out"))
    sync_sheets = "--sync-sheets" in args
    dry_run_sheets = "--dry-run-sheets" in args
    schema_ver = _parse_flag(args, "--schema", "v5")
    schema = load_sheet_schema(schema_ver)
    now_dt = now_ist()
    window = classify_live_window(now_dt)

    sa_env = get(ENV, "GCP_SERVICE_ACCOUNT", "")
    sid_env = strip(get(ENV, "TRACKER_SHEET_ID", ""))
    tok_cached = nothing
    sheet_focus = FocusItem[]
    if sync_sheets && !isempty(strip(sa_env)) && !isempty(sid_env)
        try
            tok_cached = fetch_sheets_access_token(sa_env)
            sheet_focus = JeffSunNSE.read_focus_watchlist_items(tok_cached, sid_env)
            !isempty(sheet_focus) && println("Loaded $(length(sheet_focus)) manual trade input(s) from Focus & Watchlist")
        catch err
            @warn "Could not read Focus & Watchlist inputs; using scanner defaults" err
        end
    end

    ind_map = load_industry_map()
    etf_set = Set([uppercase(replace(strip(s), r"\.(NS|BO)$" => "")) for s in cfg.sector_etfs])
    scan_syms = unique(vcat(copy(cfg.scanner_symbols), [f.symbol for f in sheet_focus]))
    categories = Dict{String, String}()
    for s in scan_syms
        clean_s = uppercase(replace(strip(s), r"\.(NS|BO)$" => ""))
        categories[s] = clean_s in etf_set ? "ETF" : get(ind_map, clean_s, "")
    end
    for f in sheet_focus
        !isempty(strip(f.industry)) && (categories[f.symbol] = f.industry)
    end

    payload = build_live_payload(
        cfg,
        scan_syms;
        categories = categories,
        daily_fetcher = sym -> fetch_daily(sym, "15mo"),
        intraday_fetcher = sym -> fetch_intraday(sym),
        m30_fetcher = sym -> fetch_m30(sym),
        current_ist = now_dt,
        force = force,
    )
    println("Window: $(window) | Status: $(payload.status) — $(payload.reason) ($(payload.run_ist))")
    println(payload.delay_label)
    for q in payload.scanner
        @printf("  %-12s %-12s LTP=%s PVol=%s M30=%s\n",
            q.symbol, q.tier,
            q.ltp === nothing ? "—" : @sprintf("₹%.2f", q.ltp),
            q.pvol === nothing ? "—" : @sprintf("%.2fx", q.pvol),
            q.m30.ok ? @sprintf("₹%.2f", q.m30.orh) : "proxy")
    end

    # Build clean 15-col 9:45 Queue rows (TODAY!A32:O46): prefer real Sheet Focus & Watchlist inputs!
    today_d = Date(now_dt)
    one_r = cfg.rules.capital_inr * regime_risk_pct(parse_regime(cfg.rules.active_regime), cfg)
    max_pos = cfg.rules.capital_inr * cfg.rules.max_single_pos_pct
    ctx = QueueContext(
        today = today_d, now_ist = now_dt, holidays = cfg.holidays,
        one_r = one_r, max_pos_inr = max_pos, nifty_ext = payload.nifty_ext,
        run_ist = payload.run_ist,
    )
    focus_items = if !isempty(sheet_focus)
        sheet_focus
    else
        tmp = FocusItem[]
        for q in payload.scanner
            if q.tier == "FOCUS READY" && length(tmp) < 5 && !occursin("ETF", q.category)
                push!(tmp, FocusItem(q.symbol; earnings_checked = nothing))
            end
        end
        tmp
    end
    queue_rows = isempty(payload.scanner) ? QueueRow[] : build_queue(focus_items, payload.scanner, cfg, ctx)

    if !isempty(payload.scanner)
        csv_p = write_live_quotes_csv(joinpath(out_dir, "live_quotes.csv"), payload; window = window)
        write_compute_status_csv(joinpath(out_dir, "compute_status.csv"), "live", payload.status, "$(window) | $(length(payload.scanner)) syms | q=$(length(queue_rows)) | sheet_focus=$(length(sheet_focus))")
        println("Saved CSV: $(csv_p) (Queue rows=$(length(queue_rows)), sheet_focus=$(length(sheet_focus)))")
    end

    # Read-only in-memory open positions fetch from Trade Journal ONLY during 15:05_EXIT (never logged/written/uploaded).
    closing_cues = ClosingWindowCue[]
    if window == "15:05_EXIT" && sync_sheets && !isempty(strip(sa_env)) && !isempty(sid_env) && payload.status != "SKIPPED"
        try
            tok_cached = tok_cached === nothing ? fetch_sheets_access_token(sa_env) : tok_cached
            open_pos = JeffSunNSE.read_open_journal_entries(tok_cached, sid_env)
            quote_map = Dict{String, LiveQuote}(uppercase(replace(strip(q.symbol), r"\.(NS|BO)$" => "")) => q for q in payload.scanner)
            for ep in open_pos
                lq = get(quote_map, ep.symbol, nothing)
                push!(closing_cues, evaluate_1505_exit_window(ep, lq, today_d, cfg.holidays, cfg))
            end
        catch err
            @warn "15:05_EXIT read-only position fetch skipped" err
        end
    end

    # Build structured signal records, dedup against Signal_Log tab, record newly fired signals, and emit TSV for ntfy.sh
    all_signals = JeffSunNSE.build_signal_log_entries(window, today_d, payload.run_ist, queue_rows, closing_cues; nifty_ext = payload.nifty_ext)
    seen_keys = Set{String}()
    if sync_sheets && tok_cached !== nothing && !isempty(sid_env) && !isempty(all_signals) && payload.status != "SKIPPED"
        try
            log_rows = JeffSunNSE.read_signal_log_rows(tok_cached, sid_env)
            seen_keys = JeffSunNSE.parse_signal_log_keys(log_rows)
        catch err
            @warn "Signal_Log dedup read failed; continuing fail-soft" err
        end
    end
    unseen_signals = JeffSunNSE.filter_unseen_signals(all_signals, seen_keys)

    if sync_sheets && tok_cached !== nothing && !isempty(sid_env) && !isempty(unseen_signals) && payload.status != "SKIPPED"
        try
            new_rows = [JeffSunNSE.format_signal_log_row(s) for s in unseen_signals]
            n_app = JeffSunNSE.append_signal_log_rows!(tok_cached, sid_env, new_rows)
            println("Signal_Log: appended $(n_app) new signal row(s)")
        catch err
            @warn "Signal_Log append failed (non-fatal)" err
        end
    end

    mkpath(out_dir)
    alerts_p = joinpath(out_dir, "live_alerts.tsv")
    open(alerts_p, "w") do io
        for s in unseen_signals
            println(io, "$(s.kind)\t$(s.date_str)\t$(s.symbol)\t$(s.verdict)\t$(s.message)")
        end
    end

    if (sync_sheets || dry_run_sheets) && payload.status != "SKIPPED"
        updates = build_live_sheet_updates(
            payload, cfg;
            window = window,
            closing_cues = closing_cues,
            queue_rows = queue_rows,
            industry_map = ind_map,
            schema = schema,
        )
        sr = sync_to_google_sheets(updates; dry_run = dry_run_sheets)
        println("Google Sheets sync ($(schema.version)): $(sr.status) — $(sr.message)")
        if sr.status == "SYNCED"
            tok = tok_cached === nothing ? fetch_sheets_access_token(sa_env) : tok_cached
            filled = backfill_focus_industries!(tok, sid_env, ind_map)
            filled > 0 && println("Backfilled $(filled) blank Industry cell(s) on Focus & Watchlist")
        end
    end
end

function _cmd_backtest(cfg::TrackerConfig, args::Vector{String})
    out_dir = _parse_flag(args, "--out-dir", joinpath(REPO_ROOT, "julia", "out", "backtests"))
    limit = parse(Int, _parse_flag(args, "--limit", "50"))
    uni = load_universe()
    subset = uni[1:min(limit, length(uni))]
    println("Running backtest sweep over $(length(subset)) symbols on $(Threads.nthreads()) thread(s)...")
    nifty = fetch_daily(cfg.benchmarks.nifty, "5y")
    histories = Dict{String, DailyOHLCV}()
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

function _print_hits(title::AbstractString, hits::Vector{ScreenerHit}; max_show::Int = 10)
    isempty(hits) && return
    println("\n[$(title) — $(length(hits)) hit(s)]")
    for h in hits[1:min(max_show, end)]
        @printf("  %-12s %-20s Close=₹%-8.2f ADR=%-6s Ext=%-6s %s\n",
            h.symbol, first(h.industry, 20), h.close,
            h.adr20_pct === nothing ? "—" : @sprintf("%.1f%%", h.adr20_pct),
            h.ext_50ma_atr === nothing ? "—" : @sprintf("%.2fx", h.ext_50ma_atr),
            h.detail)
    end
end

function _cmd_screens(cfg::TrackerConfig, args::Vector{String})
    offline = "--demo" in args
    out_dir = _parse_flag(args, "--out-dir", joinpath(REPO_ROOT, "julia", "out"))
    excl = _parse_csv_list(_parse_flag(args, "--exclude", ""))
    excl_final = isempty(excl) ? cfg.evening.exclude_industries : excl
    if offline
        nifty = _synthetic_series("^NSEI", 280; start_px = 22_000.0, drift = 0.0005, vol_base = 0.0, seed = 9)
        metrics = [
            compute_metrics("ENGINERSIN", "Capital Goods", _synthetic_series("ENGINERSIN", 280; start_px = 180.0, drift = 0.0020, vol_base = 1_500_000.0, seed = 1)),
            compute_metrics("DATAPATTNS", "Capital Goods", _synthetic_series("DATAPATTNS", 280; start_px = 2_100.0, drift = 0.0018, vol_base = 220_000.0, seed = 2)),
            compute_metrics("NIFTYBEES", "ETF", _synthetic_series("NIFTYBEES", 280; start_px = 250.0, drift = 0.0006, vol_base = 500_000.0, seed = 5)),
            compute_metrics("IPOFRESH", "Consumer Services", _synthetic_series("IPOFRESH", 120; start_px = 300.0, drift = 0.0022, vol_base = 1_000_000.0, seed = 7)),
            compute_metrics("HDFCBANK", "Financial Services", _synthetic_series("HDFCBANK", 280; start_px = 1_650.0, drift = 0.0012, vol_base = 6_000_000.0, seed = 3)),
        ]
    else
        limit = parse(Int, _parse_flag(args, "--limit", "100"))
        uni = load_universe()
        subset = uni[1:min(limit, length(uni))]
        println("Scanning $(length(subset)) NSE stocks + benchmarks across 13 Jeff Sun screeners...")
        nifty = try
            fetch_daily(cfg.benchmarks.nifty, cfg.evening.yahoo_range)
        catch
            nothing
        end
        metrics = StockMetrics[]
        for entry in subset
            try
                push!(metrics, compute_metrics(entry.symbol, entry.industry, fetch_daily(entry.symbol, cfg.evening.yahoo_range)))
            catch
            end
        end
    end

    rep = screen_all(metrics, nifty, cfg; exclude_industries = excl_final)
    println("=== Jeff Sun 15-Screener Suite ($(rep.scanned_n) symbols | excl: $(isempty(rep.excluded_industries) ? "none" : join(rep.excluded_industries, ", "))) ===")
    _print_hits("1. Stage 2 Trend", rep.stage2_trend)
    _print_hits("2. MA Contraction (6-MA)", rep.ma_contraction)
    _print_hits("3. VCP / Daily Tightness", rep.vcp_tightness)
    _print_hits("4. Pocket Pivots", rep.pocket_pivots)
    _print_hits("5. High-ADR Momentum (5%+)", rep.high_adr_momentum)
    _print_hits("6. IPO Base (<252d)", rep.ipo_base)
    _print_hits("7. Liquid ETFs (RVOL-exempt)", rep.liquid_etfs)
    _print_hits("8. Mega-Cap Liquid (RVOL-exempt)", rep.megacap_liquid)
    _print_hits("9. Gap-Up Continuation (5%+)", rep.gap_up_continuation)
    _print_hits("10. Reversal / Shakeout", rep.reversal_setups)
    _print_hits("11. Resilience & VARS", rep.resilience_rs)
    _print_hits("12. Mean-Reversion Pullback", rep.mean_reversion_pullback)
    _print_hits("13. Focus Intraday Reversal", rep.focus_intraday_reversal)
    _print_hits("14. High ADR% + Inside Day", rep.high_adr_inside_day)
    _print_hits("15. PEG Delayed Reaction (PEAD)", rep.peg_delayed_reaction)

    if !offline
        csv_p = write_screener_suite_csv(joinpath(out_dir, "screener_suite.csv"), rep)
        println("\nSaved CSV: $(csv_p)")
    end
end

function _cmd_lod(cfg::TrackerConfig, args::Vector{String})
    if length(args) < 4
        println(stderr, "Usage: julia --project=julia julia/bin/nse_tracker.jl lod <SYMBOL> <ENTRY> <LOD> <ATR14>")
        exit(2)
    end
    sym = args[1]
    entry = parse(Float64, args[2])
    lod = parse(Float64, args[3])
    atr = parse(Float64, args[4])
    p = lod_calculator(sym, entry, lod, atr, cfg)
    println("=== LoD & 3-Stop Ladder Calculator: $(p.symbol) ===")
    @printf("  Status:        %s (LoD dist = %.1f%% of ATR)\n", p.status, p.lod_pct_atr * 100.0)
    @printf("  Max entry:     ₹%.2f (strict 50%%) | ₹%.2f (hard 60%%)\n", p.max_entry_50, p.max_entry_60)
    @printf("  Size (CNC):    %d sh (₹%.2f notional | risk/sh ₹%.2f)\n", p.qty, p.notional_inr, p.risk_per_share)
    @printf("  3-Stop Ladder: S1=₹%.2f | S2=₹%.2f | S3(LoD)=₹%.2f\n", p.s1, p.s2, p.s3_lod)
    @printf("  Targets:       T1(+2R)=₹%.2f | EarlyBE(+4R)=₹%.2f | GTT Cap=₹%.2f\n", p.t1_2r, p.t_4r, p.gtt_cap)
    println("  Kite Order:    $(p.kite_order)")
end

function _cmd_reentry(cfg::TrackerConfig, args::Vector{String})
    if length(args) < 2
        println(stderr, "Usage: julia --project=julia julia/bin/nse_tracker.jl reentry <ENTRY> <STOP> [--prior-loss-r 0.67] [--max-loss-r 1.0]")
        exit(2)
    end
    entry = parse(Float64, args[1])
    stop = parse(Float64, args[2])
    prior_loss = parse(Float64, _parse_flag(args, "--prior-loss-r", "0.67"))
    max_loss = parse(Float64, _parse_flag(args, "--max-loss-r", "1.0"))
    p = reentry_sizing_plan(entry, stop, cfg; prior_loss_r = prior_loss, max_total_loss_r = max_loss)
    println("=== Jeff Sun Re-Entry Sizing Plan (Ch. 6 / R186) ===")
    @printf("  Status:          %s\n", p.status)
    @printf("  Prior loss:      -%.2fR | Remaining budget: %.2fR (₹%.2f)\n", p.prior_loss_r, p.remaining_risk_r, p.remaining_risk_inr)
    @printf("  Entry / Stop:    ₹%.2f / ₹%.2f (risk/sh ₹%.2f)\n", p.entry_price, p.stop_price, p.risk_per_share)
    @printf("  Max CNC Size:    %d sh (₹%.2f notional)\n", p.qty, p.notional_inr)
    println("  Note:            $(p.note)")
end

function _cmd_events(cfg::TrackerConfig, args::Vector{String})
    days = parse(Int, _parse_flag(args, "--days", "45"))
    today_dt = Date(now_ist())
    evs = upcoming_market_events(today_dt; within_days = days, holidays = cfg.holidays)
    println("=== Upcoming NSE & Global Market Structure Dates ($(today_dt) + $(days)d) ===")
    if isempty(evs)
        println("  (no recurring events in window)")
    else
        for e in evs
            @printf("  %s  [%-6s]  %-36s  %s\n", e.date, e.scope, e.name, e.note)
        end
    end
end

function _cmd_scale_out(args::Vector{String})
    if length(args) < 2
        println(stderr, "Usage: julia --project=julia julia/bin/nse_tracker.jl scale-out <SMA50> <ATR14>")
        exit(2)
    end
    sma50 = parse(Float64, args[1])
    atr = parse(Float64, args[2])
    println("=== Jeff Sun Multi-Tier ATR% Profit Scaling Ladder (50-DMA=₹$(sma50), ATR14=₹$(atr)) ===")
    for t in atr_scale_out_ladder(sma50, atr)
        @printf("  %4.0fx ATR -> ₹%-9.2f | Sell %-7s | %s\n", t.multiple_atr, t.price, t.sell_pct_label, t.action)
    end
end

function _cmd_risk_math(cfg::TrackerConfig, args::Vector{String})
    wr = parse(Float64, _parse_flag(args, "--wr", "0.35"))
    win_r = parse(Float64, _parse_flag(args, "--win-r", "4.0"))
    loss_r = parse(Float64, _parse_flag(args, "--loss-r", "0.67"))
    rp = parse(Float64, _parse_flag(args, "--risk-pct", string(cfg.rules.risk_pct[cfg.rules.active_regime])))
    ex = expectancy_summary(; win_rate = wr, avg_win_r = win_r, avg_loss_r = loss_r, risk_pct = rp, trades = 100)
    println("=== R-Multiple Expectancy (WR=$(round(wr * 100; digits=1))%, +$(win_r)R / -$(loss_r)R, risk=$(round(rp * 100; digits=2))%) ===")
    @printf("  Expectancy: %.3fR/trade | Breakeven WR: %.1f%% | 1 win covers %.1f losses | PF: %.2f | 100-trade return: %.1f%%\n",
        ex.expectancy_r, ex.breakeven_win_rate * 100.0, ex.losses_covered_per_win, ex.profit_factor, ex.compounded_return_pct)

    println("\n=== Losing Streak Calculator (500-trade sample) ===")
    for r in losing_streak_table(; trades = 500)
        @printf("  WR=%4.0f%% -> expected max losing streak: %d\n", r.win_rate * 100.0, r.expected_max_streak)
    end

    mc = equity_curve_mc(; sims = 1000, trades = 500, win_rate = wr, avg_win_r = win_r, avg_loss_r = loss_r, risk_pct = rp, seed = 42)
    println("\n=== Monte Carlo Equity Curve (1,000 sims x 500 trades) ===")
    @printf("  Return:  median=+%.1f%% | p5=%.1f%% | p95=+%.1f%%\n", mc.median_return_pct, mc.p5_return_pct, mc.p95_return_pct)
    @printf("  Max DD:  median=-%.1f%% | worst=-%.1f%% | median max losing streak: %.0f\n", mc.median_max_dd_pct, mc.worst_max_dd_pct, mc.median_max_losing_streak)
end

function _cmd_watch_guide(args::Vector{String})
    state_path = _parse_flag(args, "--state", joinpath(REPO_ROOT, "docs", "guide", "guide_watch_state.json"))
    report_path = _parse_flag(args, "--report", joinpath(REPO_ROOT, "julia", "out", "guide_watch_report.md"))
    update_state = "--update-state" in args
    res = check_guide_updates(; state_path = state_path, report_path = report_path, update_state = update_state)
    d = res.diff
    s = res.snapshot
    println("=== Weekly Jeff Sun Guide & X-Post Watch ===")
    println("  Modified:    $(s.modified_time)")
    println("  @jfsrev X:   $(length(s.x_status_ids)) | Curated X: $(length(s.curated_x_links)) | Images: $(length(s.guide_images)) | RSS: $(length(s.rss_links))")
    println("  Has changes: $(d.has_changes) ($(d.note))")
    println("  Report:      $(report_path)")
    gh_out = get(ENV, "GITHUB_OUTPUT", "")
    if !isempty(gh_out)
        open(gh_out, "a") do io
            println(io, "has_changes=$(d.has_changes ? "true" : "false")")
            println(io, "new_x_count=$(length(d.new_x_ids))")
            println(io, "new_curated_x_count=$(length(d.new_curated_x_links))")
            println(io, "new_image_count=$(length(d.new_guide_images))")
            println(io, "new_rss_count=$(length(d.new_rss_links))")
        end
    end
end

function _cmd_confluence(cfg::TrackerConfig, args::Vector{String})
    offline = "--demo" in args
    if offline
        nifty = _synthetic_series("^NSEI", 280; start_px = 22_000.0, drift = 0.0005, vol_base = 0.0, seed = 9)
        metrics = [
            compute_metrics("ENGINERSIN", "Capital Goods", _synthetic_series("ENGINERSIN", 280; start_px = 180.0, drift = 0.0020, vol_base = 1_500_000.0, seed = 1)),
            compute_metrics("DATAPATTNS", "Capital Goods", _synthetic_series("DATAPATTNS", 280; start_px = 2_100.0, drift = 0.0018, vol_base = 220_000.0, seed = 2)),
            compute_metrics("HDFCBANK", "Financial Services", _synthetic_series("HDFCBANK", 280; start_px = 1_650.0, drift = 0.0012, vol_base = 6_000_000.0, seed = 3)),
            compute_metrics("NIFTYBEES", "ETF", _synthetic_series("NIFTYBEES", 280; start_px = 250.0, drift = 0.0006, vol_base = 500_000.0, seed = 5)),
            compute_metrics("IPOFRESH", "Consumer Services", _synthetic_series("IPOFRESH", 120; start_px = 300.0, drift = 0.0022, vol_base = 1_000_000.0, seed = 7)),
        ]
    else
        limit = parse(Int, _parse_flag(args, "--limit", "100"))
        uni = load_universe()
        subset = uni[1:min(limit, length(uni))]
        nifty = try
            fetch_daily(cfg.benchmarks.nifty, cfg.evening.yahoo_range)
        catch
            nothing
        end
        metrics = fetch_daily_batch(subset; range_str = cfg.evening.yahoo_range, max_concurrency = 8).metrics
    end
    suite = screen_all(metrics, nifty, cfg)
    conf = build_confluence_report(metrics, nifty, suite, cfg)
    println("=== Jeff Sun Confluence & 4-Bucket Watchlist Feeds ($(conf.scanned_n) scanned) ===")
    println("  Focus (<=5): $(length(conf.focus)) | Stalking: $(length(conf.stalking)) | Episodic Pivots: $(length(conf.episodic_pivots)) | Top Themes: $(length(conf.top_themes))")
    println("\n[Top 5 Themes — RS_STS%]")
    for t in conf.top_themes
        @printf("  #%d %-22s stk=%-3d >50D=%5.1f%% RS_STS=%s\n", t.rank, first(t.industry, 22), t.stocks, t.pct_gt_50dma, t.rs_sts_pct === nothing ? "—" : @sprintf("%.2f", t.rs_sts_pct))
    end
    println("\n[Confluence-Ranked Candidates]")
    for c in conf.ranked_candidates[1:min(10, end)]
        @printf("  #%d %-12s %-14s Hits=%d Theme=#%d Score=%6.1f AntiChase=%s\n",
            c.rank, c.symbol, c.bucket, c.screen_hit_count, c.theme_rs_rank, c.confluence_score, c.anti_chase.label)
    end
end

function _cmd_sheets_dry_run(cfg::TrackerConfig)
    nifty = _synthetic_series("^NSEI", 280; start_px = 22_000.0, drift = 0.0005, vol_base = 0.0, seed = 9)
    metrics = [
        compute_metrics("ENGINERSIN", "Capital Goods", _synthetic_series("ENGINERSIN", 280; start_px = 180.0, drift = 0.0020, vol_base = 1_500_000.0, seed = 1)),
        compute_metrics("DATAPATTNS", "Capital Goods", _synthetic_series("DATAPATTNS", 280; start_px = 2_100.0, drift = 0.0018, vol_base = 220_000.0, seed = 2)),
    ]
    ev = analyse_evening(metrics, Dict(cfg.benchmarks.nifty => nifty), cfg)
    suite = screen_all(metrics, nifty, cfg)
    conf = build_confluence_report(metrics, nifty, suite, cfg)
    updates = build_evening_sheet_updates(ev, conf, metrics, cfg)
    sr = sync_to_google_sheets(updates; dry_run = true)
    println("=== Pure-Julia Google Sheets Sync Dry Run ===")
    println("  Status: $(sr.status) — $(sr.message)")
    println("  Target tabs: $(join(unique([first(split(r.first, '!')) for r in updates]), ", "))")
    println("  Protected tabs (never written): Trade Journal, AI Messages")
end

function _cmd_weekly_review(cfg::TrackerConfig, args::Vector{String})
    sa_json = strip(get(ENV, "GCP_SERVICE_ACCOUNT", ""))
    sheet_id = strip(get(ENV, "TRACKER_SHEET_ID", ""))
    if isempty(sa_json) || isempty(sheet_id)
        println("weekly-review: SKIPPED (missing GCP_SERVICE_ACCOUNT or TRACKER_SHEET_ID)")
        return
    end
    as_of_raw = _parse_flag(args, "--as-of", "")
    as_of = isempty(as_of_raw) ? Date(now_ist()) : Date(as_of_raw)
    tok = fetch_sheets_access_token(sa_json)
    closed_recs = JeffSunNSE.read_closed_journal_entries(tok, sheet_id)
    sig_rows = JeffSunNSE.read_signal_log_rows(tok, sheet_id)
    sig_triggers = JeffSunNSE.parse_signal_log_triggers(sig_rows)
    cutoff = as_of - Day(7)
    sig_all = 0
    sig_7d = 0
    for r in sig_rows
        length(r) >= 4 || continue
        kind = uppercase(strip(string(r[4])))
        kind in ("GO", "EXIT") || continue
        sig_all += 1
        d = JeffSunNSE._parse_sheet_date(r[2])
        (d !== nothing && d >= cutoff && d <= as_of) && (sig_7d += 1)
    end
    latest_regime = cfg.rules.active_regime
    latest_br = nothing
    try
        d_rows = sheets_read_values(tok, sheet_id, "'Market Diary'!A3:D200")
        if !isempty(d_rows)
            last_r = d_rows[end]
            length(last_r) >= 3 && !isempty(strip(string(last_r[3]))) && (latest_regime = strip(string(last_r[3])))
            if length(last_r) >= 4
                br = tryparse(Float64, replace(strip(string(last_r[4])), "%" => ""))
                br !== nothing && (latest_br = br <= 1.0 ? br * 100.0 : br)
            end
        end
    catch
    end
    rep = JeffSunNSE.compute_weekly_review(
        closed_recs, cfg;
        as_of = as_of,
        latest_regime = latest_regime,
        latest_breadth_pct = latest_br,
        signal_triggers = sig_triggers,
        signals_fired_7d = sig_7d,
        signals_fired_all = sig_all,
    )
    msg = JeffSunNSE.format_weekly_review_ntfy(rep)
    println(msg)

    # Record aggregate (zero-P&L, zero-ticker) weekly summary row to Signal_Log for project trend tracking
    try
        wk_entry = JeffSunNSE.SignalLogEntry(
            format_ist(now_ist()), string(as_of), "WEEKLY_REVIEW", "REVIEW", "PORTFOLIO",
            rep.gate_label, rep.rolling.trades, nothing, nothing, nothing, nothing, nothing,
            nothing, nothing, nothing, "1-Exit 10-DMA | -0.67R", msg,
        )
        seen_k = JeffSunNSE.parse_signal_log_keys(sig_rows)
        if !(JeffSunNSE.signal_dedup_key(wk_entry) in seen_k)
            JeffSunNSE.append_signal_log_rows!(tok, sheet_id, [JeffSunNSE.format_signal_log_row(wk_entry)])
        end
    catch err
        @warn "weekly-review Signal_Log summary append skipped" err
    end

    ntfy_topic = JeffSunNSE.normalize_ntfy_topic(get(ENV, "NTFY_TOPIC", ""))
    if !isempty(ntfy_topic)
        try
            resp = JeffSunNSE.HTTP.post(
                "https://ntfy.sh/$(ntfy_topic)",
                ["Title" => "JeffSunNSE Weekly Review", "Priority" => "default", "Tags" => "bar_chart"],
                msg;
                request_timeout = 15,
                connect_timeout = 15,
                status_exception = false,
            )
            println("weekly-review: ntfy HTTP=$(resp.status)")
        catch err
            @warn "weekly-review ntfy push failed" exception = typeof(err)
        end
    end

    reviews_folder = strip(get(ENV, "DRIVE_REVIEWS_FOLDER_ID", ""))
    if !isempty(reviews_folder)
        md = JeffSunNSE.format_weekly_review_checklist_md(rep)
        fname = "Weekend_Review_Checklist_$(as_of).md"
        mktempdir() do td
            tmp_md = joinpath(td, fname)
            write(tmp_md, md)
            dr = JeffSunNSE.sync_file_to_drive(tmp_md, reviews_folder; sa_json = sa_json, remote_name = fname, mime_type = "text/markdown")
            println("weekly-review Drive sync: $(dr.status) — $(dr.message)")
        end
    end
end

function _cmd_drive_upload(args::Vector{String})
    src = _parse_flag(args, "--file", "")
    remote_name = _parse_flag(args, "--name", isempty(src) ? "" : basename(src))
    folder_env = _parse_flag(args, "--folder-env", "DRIVE_REVIEWS_FOLDER_ID")
    folder_id = strip(get(ENV, folder_env, ""))
    dry_run = "--dry-run" in args
    if isempty(src)
        println(stderr, "Usage: drive-upload --file PATH [--name REMOTE_NAME] [--folder-env ENV_VAR] [--dry-run]")
        exit(2)
    end
    res = JeffSunNSE.sync_file_to_drive(src, folder_id; remote_name = remote_name, dry_run = dry_run)
    println("drive-upload ($(folder_env)): $(res.status) — $(res.message)")
    !res.ok && exit(1)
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
    elseif cmd == "audit"
        include(joinpath(REPO_ROOT, "julia", "tools", "generate_audit.jl"))
    elseif cmd == "watch-guide"
        _cmd_watch_guide(rest)
    elseif cmd == "screens"
        _cmd_screens(cfg, rest)
    elseif cmd == "confluence"
        _cmd_confluence(cfg, rest)
    elseif cmd == "sheets-dry-run"
        _cmd_sheets_dry_run(cfg)
    elseif cmd == "universe-sync"
        _cmd_universe_sync(cfg, rest)
    elseif cmd == "weekly-review"
        _cmd_weekly_review(cfg, rest)
    elseif cmd == "drive-upload"
        _cmd_drive_upload(rest)
    elseif cmd == "lod"
        _cmd_lod(cfg, rest)
    elseif cmd == "reentry"
        _cmd_reentry(cfg, rest)
    elseif cmd == "events"
        _cmd_events(cfg, rest)
    elseif cmd == "scale-out"
        _cmd_scale_out(rest)
    elseif cmd == "risk-math"
        _cmd_risk_math(cfg, rest)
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
        println(stderr, "Commands: info | demo | check-rules | audit | watch-guide | screens | confluence | sheets-dry-run | universe-sync | weekly-review | drive-upload | lod | reentry | events | scale-out | risk-math | sizing-table | movers | routine | evening | live | backtest")
        println(stderr, "Flags:    --legacy (use config/tracker.json) | --config PATH")
        exit(2)
    end
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
