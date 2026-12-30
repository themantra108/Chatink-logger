module NseTracker

using Dates
using JSON3
using Logging
using PrecompileTools
using Printf
using TimeZones
using Tables
using Arrow
using HTTP

include("errors.jl")
include("types.jl")
include("config.jl")
include("calendar.jl")
include("screens.jl")
include("indicators.jl")
include("series.jl")
include("yahoo.jl")
include("universe.jl")
include("evening.jl")
include("csv_export.jl")

log_info(msg::AbstractString) = @info msg
log_warn(msg::AbstractString) = @warn msg
log_error(msg::AbstractString) = @error msg

export Aggressive,
    Selective,
    Defensive,
    Regime,
    AssetKind,
    EquityETF,
    MegaCapKind,
    EquityKind,
    TrackerConfig,
    DailySeries,
    Bar,
    Metrics,
    ScreenFlags,
    EveningPayload,
    ConfigError,
    CalendarError,
    DataError,
    FetchError,
    SheetError,
    CoverageError,
    load_config,
    tracker_sheet_id,
    parse_regime,
    dispatch_rule,
    risk_pct,
    output_enabled,
    IST,
    now_ist,
    is_trading_day,
    is_weekend,
    is_holiday,
    session_bounds,
    in_trading_hours,
    minutes_since_open,
    next_trading_day,
    format_run_ist,
    log_info,
    log_warn,
    log_error,
    compute_metrics,
    compute_screens,
    rs_rankings,
    nifty_up_streak,
    projected_volume,
    analyse_evening,
    run_evening,
    fixture_fetcher,
    load_universe_csv,
    load_series_csv,
    write_evening_csvs,
    REPO_ROOT

@setup_workload begin
    cfg = load_config()
    @compile_workload begin
        load_config()
        parse_regime("Selective")
        dispatch_rule(cfg.dispatch, EquityKind(), cfg.rules.active_regime)
        regime_name(cfg.rules.active_regime)
        is_trading_day(Date(2026, 12, 30), cfg.holidays)
        session_bounds(cfg, Date(2026, 12, 30))
        minutes_since_open(cfg, ZonedDateTime(DateTime(2026, 12, 30, 10, 0), IST))
    end
end

end # module
