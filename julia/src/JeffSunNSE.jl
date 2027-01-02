"""
    JeffSunNSE

Modern Julia 1.13+ implementation of the Jeff Sun long-only NSE cash (CNC)
swing trading system (`v5.3.0`), preserving all guide thresholds from
`config/jeff_original_guide.json` and 55/55 implemented rules in `docs/guide/jeff_guide_rules.yaml`.
"""
module JeffSunNSE

using Base64
using Dates
using HTTP
using JSON
using PrecompileTools
using Printf
using Random
using SHA
using Statistics

include("config.jl")
include("errors.jl")
include("calendar.jl")
include("charges.jl")
include("indicators.jl")
include("screen_definitions.jl")
include("queue.jl")
include("journal.jl")
include("domain_types.jl")
include("evening.jl")
include("setup_filters.jl")
include("live.jl")
include("backtest.jl")
include("yahoo.jl")
include("ohlcv_cache.jl")
include("screen_runner.jl")
include("confluence.jl")
include("exports.jl")
include("universe_sync.jl")
include("providers.jl")
include("cli_helpers.jl")
include("sheets_api.jl")
include("sheets_sync.jl")
include("guide_watch.jl")
include("exit_and_risk_rules.jl")

# Julia 1.11+ `public` marks non-exported module API helpers cleanly without polluting namespaces
public FetchOk, FetchErr, FetchResult, FetchStats,
       HEALTH_EXCL_TOKENS, HEALTH_SYMBOL_TOKENS, FUNDAMENTALS_HEADERS,
       NSE_EQUITY_L_URL, NSE_BHAVCOPY_FMT, BSE_BHAVCOPY_FMT,
       NSE_MAINBOARD_SERIES, BSE_MAINBOARD_SERIES, INDIA_UNIVERSE_HEADERS,
       FORBIDDEN_HEADER_TOKENS, SCAN_CANDIDATE_HEADERS, MARKET_DIARY_HEADERS,
       COMPUTE_STATUS_HEADERS, CONFLUENCE_HEADERS, WATCHLIST_BUCKET_HEADERS,
       THEME_HEADERS, LIVE_QUOTE_HEADERS, EOD_CACHE_HEADERS,
       FORBIDDEN_WRITE_TABS, GUIDE_URL, FEED_URL, format_live_alerts_tsv,
       parse_open_journal_entries, read_open_journal_entries,
       HighVelocityCandidate, screen_high_velocity_quality,
       WatchlistRotation, assign_rotating_watchlists,
       FocusGapAssessment, evaluate_focus_gap_up, detect_failed_breakout_reclaim,
       RestraintChecklistResult, check_control_and_restraint,
       DPExitModeCue, dp_exit_mode_cue,
       round_nse_tick, vars_daily_atr, ibd_rs_raw, ibd_rs_ratings,
       ExtractedRuleSignal, extract_public_guide_structure,
       write_rule_discovery_diff_md, generate_rule_discovery_diff,
       DRIVE_SCOPE, ensure_sheet_columns!, fetch_drive_access_token,
       drive_upload_or_update, sync_file_to_drive,
       parse_closed_journal_entries, read_closed_journal_entries,
       EOD_BARS_HEADERS, write_eod_bars_csv,
       ReviewBucketStats, WeeklyReviewReport, compute_weekly_review,
       format_weekly_review_ntfy, format_weekly_review_checklist_md,
       ATLAS10X_CHARTINK_CLAUSE, normalize_ntfy_topic,
       parse_focus_watchlist_rows, read_focus_watchlist_items,
       SIGNAL_LOG_TAB, SIGNAL_LOG_HEADERS,
       parse_signal_log_keys, parse_signal_log_triggers,
       read_signal_log_rows, append_signal_log_rows!,
       SignalLogEntry, signal_dedup_key, build_signal_log_entries,
       filter_unseen_signals, format_signal_log_row

export JeffSunError, SheetsAPIError, CoverageError, YahooFetchError, BhavcopyNotFoundError,
       SessionConfig, RulesConfig, DispatchRule, ChargesConfig, EveningConfig,
       LiveConfig, BenchmarksConfig, TrackerConfig, UniverseEntry,
       REPO_ROOT, DEFAULT_CONFIG_PATH, LEGACY_CONFIG_PATH, DEFAULT_UNIVERSE_PATH,
       load_config, load_universe, dispatch_rule,
       IST_OFFSET, now_ist, utc_to_ist, unix_to_ist, parse_hhmm,
       is_weekend, is_holiday, is_trading_day, session_bounds,
       in_trading_hours, minutes_since_open, next_trading_day,
       prev_trading_day, trading_days_between, trading_days_held, format_ist,
       MarketCalendarEvent, annual_market_events, upcoming_market_events,
       cnc_charges, net_pnl,
       OHLCVSeries, DailyOHLCV, IntradaySeries, StockMetrics, slice_series, view_series, filter_valid,
       sma_last, ema_last, true_range, atr14, adr20_pct, compute_metrics,
       pct_rank_last, rs_rankings, nifty_up_streak, projected_volume,
       rvol_ratio, rvol50, return_pct_over, roc_pct, vars_score, is_pocket_pivot,
       ma_bundle, ma_contraction_spread, price_linearity_score,
       ScreenFlags, compute_screens,
       M30Result, FocusItem, MacroEvent, LiveQuote, QueueContext, QueueRow,
       earnings_ok, macro_blocks, death_cross_status, queue_symbols,
       build_queue_row, build_queue,
       JournalEntry, ExitCue, TradeSummary,
       cue_for_entry, asset_type, summarize_closed_trades, industry_guard_warnings,
       AbstractMarketRegime, AggressiveRegime, SelectiveRegime, DefensiveRegime,
       regime_name, parse_regime, regime_risk_pct, lod_cap_atr,
       AbstractAssetClass, CashEquity, LiquidETF, MegaCapEquity,
       asset_class_name, parse_asset_class, asset_dispatch_rule, max_ext_cap, requires_rvol,
       AbstractDataProvider, NSEMasterSource, BSEMasterSource,
       ChartinkSource, ScreenerInSource, YahooSource,
       provider_name, ProviderStatus, fetch_data,
       AbstractScreener, ScreenerSpec, GuideRuleMeta,
       REGISTERED_SCREENERS, REGISTERED_GUIDE_RULES, CORE_SCREENERS,
       @screener, @guide_rule, register_guide_rule!,
       SCR_STAGE2_CORE, SCR_HIGH_ADR, SCR_MEGACAP_CORE, SCR_IPO_CORE,
       IndustryRank, CandidateRow, EveningResult, analyse_evening,
       StrongestMoverRow, StrongestMoversReport, screen_strongest_movers,
       SizingTableRow, build_sizing_table,
       DrawdownGuardStatus, check_two_week_drawdown_guard,
       IndexExtensionRead, classify_index_extension,
       PostMarketRoutine, build_post_market_routine,
       LivePayload, m30_orh, scanner_tier, nifty_gap_caution, build_live_payload,
       BacktestTrade, SweepRow, ProposalComparisonRow, simulate_symbol, sweep,
       compare_proposed_rules, write_backtest_reports,
       normalize_yahoo_symbol, fetch_yahoo_chart, chart_to_daily, chart_to_intraday,
       fetch_daily, fetch_intraday, fetch_m30, fetch_daily_batch,
       DEFAULT_OHLCV_CACHE_PATH, merge_ohlcv, load_ohlcv_cache, save_ohlcv_cache,
       fetch_daily_incremental,
       write_safe_csv, write_scan_candidates_csv, write_market_diary_csv,
       write_compute_status_csv, write_confluence_csv, write_watchlist_buckets_csv,
       write_themes_csv, write_live_quotes_csv, write_eod_cache_csv,
       DEFAULT_INDIA_UNIVERSE_PATH,
       IndiaUniverseRow, BhavcopyRow, UniverseDiff,
       parse_nse_equity_l, parse_udiff_bhavcopy, merge_india_universe,
       is_recent_ipo, diff_india_universe, stage1_bhavcopy_filter,
       save_india_universe, load_india_universe, to_universe_entries,
       fetch_nse_equity_l, fetch_latest_bhavcopy, sync_india_universe,
       DEFAULT_FUNDAMENTALS_CACHE_PATH, FundamentalsRecord,
       is_health_pharma_excluded, load_industry_map,
       parse_screener_html, load_fundamentals_cache, save_fundamentals_cache,
       enrich_fundamentals_batch, verify_bhavcopy_vs_yahoo,
       ScreenerHit, ScreenerSuiteReport,
       screen_stage2_trend, screen_ma_contraction, screen_vcp_tightness,
       screen_pocket_pivots, screen_high_adr_momentum, screen_ipo_base,
       screen_liquid_etfs, screen_megacap_liquid, screen_gap_up_continuation,
       screen_reversal_setups, screen_resilience_rs,
       screen_mean_reversion_pullback, screen_focus_intraday_reversal,
       screen_high_adr_inside_day, screen_peg_delayed_reaction,
       screen_all, write_screener_suite_csv,
       ThemeRank, AntiChaseFlags, ConfluenceCandidate, ConfluenceReport,
       consecutive_up_days, detect_dma20_rejection, days_since_pivot, compute_anti_chase_flags,
       compute_theme_rankings, build_confluence_report,
       SectorExtensionAlert, compute_sector_extension_alerts,
       classify_live_window, ClosingWindowCue, evaluate_1505_exit_window,
       LoDPlan, lod_calculator,
       ReentryPlan, reentry_sizing_plan,
       ScaleOutTier, atr_scale_out_ladder,
       EnhancedPositionCue, position_management_cue,
       LosingStreakRow, losing_streak_table,
       ExpectancySummary, expectancy_summary,
       MonteCarloResult, equity_curve_mc,
       DEFAULT_SHEET_SCHEMA_PATH, SheetSchema, load_sheet_schema,
       sign_rs256_jwt, fetch_sheets_access_token,
       sheets_read_values, sheets_batch_update_values, sheets_apply_batch_requests, ensure_sheet_tab!,
       format_queue_row, format_section_c_rows, build_watchlist_bucket_rows,
       build_config_export_rows, build_evening_sheet_updates,
       build_live_sheet_updates, build_market_diary_row_update, append_market_diary_if_new,
       build_focus_industry_backfill_updates, backfill_focus_industries!, sync_to_google_sheets,
       GuideSnapshot, GuideDiff,
       parse_guide_html, parse_rss_feed, diff_guide_snapshots,
       load_watch_state, save_watch_state, write_watch_report_md,
       fetch_public_text, check_guide_updates

# Self-contained inline synthetic PrecompileTools workload (always runs even without config files on disk)
@setup_workload begin
    _cfg = TrackerConfig(
        "v5.3.0-precompile",
        "Asia/Kolkata",
        SessionConfig("09:15", "15:30", "09:45"),
        RulesConfig(
            Dict("Aggressive" => 0.005, "Selective" => 0.0035, "Defensive" => 0.0025),
            0.60, 0.50, 50, 1.5, 0.5, 375, 15, 6.0, 3, 0.25, 0.015, 3, 0.5, 10, 0.40, 5, 1500.0, 55000.0, "Selective",
        ),
        Dict(
            "Equity|Selective" => DispatchRule(4.0, 3.0, 15.0, true),
            "ETF|Selective" => DispatchRule(4.0, 1.5, 5.0, false),
            "MegaCap|Selective" => DispatchRule(4.0, 2.0, 500.0, false),
        ),
        ChargesConfig(0.0, 0.001, 0.001, 0.0000307, 0.000001, 0.00015, 0.18, 15.34, 0.00222481),
        EveningConfig(450, 50, 60, "15mo", ["Healthcare", "Pharma", "Biotech"]),
        LiveConfig("DELAYED", 20, 4),
        Date[Date(2027, 1, 26)],
        ["ENGINERSIN"],
        ["NIFTYBEES"],
        BenchmarksConfig("^NSEI", "EQUAL50ADD.NS", "NIFTYBEES.NS"),
    )
    _ds = [Date(2026, 1, 1) + Day(i) for i in 1:60]
    _cl = [100.0 + 0.5 * i for i in 1:60]
    _s = OHLCVSeries(_ds, _cl .- 0.2, _cl .+ 1.5, _cl .- 1.5, _cl, fill(200_000.0, 60))
    _json_sample = "{\"chart\":{\"result\":[{\"timestamp\":[1700000000]}]}}"
    @compile_workload begin
        _parsed = JSON.parse(_json_sample)
        _ = get(_parsed, "chart", nothing)
        _ = sma_last(_cl, 20)
        _ = ema_last(_cl, 20)
        _ = view_series(_s, 10, 50)
        _m = compute_metrics("PRECOMP", "Capital Goods", _s)
        _ = compute_screens(_s)
        _ = is_health_pharma_excluded("JUBLPHARMA", "Unclassified", _cfg.evening.exclude_industries)
        _ = asset_dispatch_rule(CashEquity(), parse_regime(_cfg.rules.active_regime), _cfg)
        for _spec in CORE_SCREENERS
            _ = _spec.predicate(_m, _cfg)
        end
    end
end

end # module JeffSunNSE
