"""
    JeffSunNSE

Modern Julia 1.13+ implementation of the Jeff Sun long-only NSE cash (CNC)
swing trading system, preserving all v4.0.0 thresholds from `config/tracker.json`
and all 38 implemented rules in `docs/jeff_guide_rules.yaml`.
"""
module JeffSunNSE

using Dates
using HTTP
using JSON
using Printf
using Random
using SHA
using Statistics

include("config.jl")
include("calendar.jl")
include("charges.jl")
include("indicators.jl")
include("screens.jl")
include("queue.jl")
include("journal.jl")
include("evening.jl")
include("guide_extras.jl")
include("live.jl")
include("backtest.jl")
include("yahoo.jl")
include("exports.jl")
include("screeners.jl")
include("tools.jl")
include("guide_watch.jl")

export SessionConfig, RulesConfig, DispatchRule, ChargesConfig, EveningConfig,
       LiveConfig, BenchmarksConfig, TrackerConfig, UniverseEntry,
       REPO_ROOT, DEFAULT_CONFIG_PATH, LEGACY_CONFIG_PATH, DEFAULT_UNIVERSE_PATH,
       load_config, load_universe, dispatch_rule,
       IST_OFFSET, now_ist, utc_to_ist, unix_to_ist, parse_hhmm,
       is_weekend, is_holiday, is_trading_day, session_bounds,
       in_trading_hours, minutes_since_open, next_trading_day,
       prev_trading_day, trading_days_between, trading_days_held, format_ist,
       MarketCalendarEvent, annual_market_events, upcoming_market_events,
       cnc_charges, net_pnl,
       OHLCVSeries, IntradaySeries, StockMetrics, slice_series, filter_valid,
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
       fetch_daily, fetch_intraday, fetch_m30,
       FORBIDDEN_HEADER_TOKENS, SCAN_CANDIDATE_HEADERS, MARKET_DIARY_HEADERS,
       COMPUTE_STATUS_HEADERS, write_safe_csv, write_scan_candidates_csv,
       write_market_diary_csv, write_compute_status_csv,
       ScreenerHit, ScreenerSuiteReport,
       screen_stage2_trend, screen_ma_contraction, screen_vcp_tightness,
       screen_pocket_pivots, screen_high_adr_momentum, screen_ipo_base,
       screen_liquid_etfs, screen_megacap_liquid, screen_gap_up_continuation,
       screen_reversal_setups, screen_resilience_rs,
       screen_mean_reversion_pullback, screen_focus_intraday_reversal,
       screen_all, write_screener_suite_csv,
       LoDPlan, lod_calculator,
       ReentryPlan, reentry_sizing_plan,
       ScaleOutTier, atr_scale_out_ladder,
       EnhancedPositionCue, position_management_cue,
       LosingStreakRow, losing_streak_table,
       ExpectancySummary, expectancy_summary,
       MonteCarloResult, equity_curve_mc,
       GUIDE_URL, FEED_URL, GuideSnapshot, GuideDiff,
       parse_guide_html, parse_rss_feed, diff_guide_snapshots,
       load_watch_state, save_watch_state, write_watch_report_md,
       fetch_public_text, check_guide_updates

end # module JeffSunNSE
