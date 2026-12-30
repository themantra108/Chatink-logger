"""Domain types. Thresholds live on `TrackerConfig`; jobs receive it explicitly."""

abstract type Regime end
struct Aggressive <: Regime end
struct Selective <: Regime end
struct Defensive <: Regime end
const RegimeValue = Union{Aggressive,Selective,Defensive}

abstract type AssetKind end
struct EquityETF <: AssetKind end
struct MegaCapKind <: AssetKind end
struct EquityKind <: AssetKind end

struct SessionWindow
    open::Time
    close::Time
    orh_ready::Time
end

struct RiskPercents
    Aggressive::Float64
    Selective::Float64
    Defensive::Float64
end

struct Rules
    risk_pct::RiskPercents
    lod_cap_atr::Float64
    lod_cap_atr_strict::Float64
    min_rvol::Float64
    pvol_haircut::Float64
    session_minutes::Int
    pvol_min_elapsed_minutes::Int
    nifty_extension_pause_atr::Float64
    max_new_entries_per_session::Int
    max_single_pos_pct::Float64
    nifty_gap_caution::Float64
    stall_min_days::Int
    stall_max_r::Float64
    win_rate_audit_min_trades::Int
    win_rate_audit_threshold::Float64
    earnings_check_valid_trading_days::Int
    ticket_size_soft_cap_inr::Float64
    capital_inr::Float64
    active_regime::RegimeValue
end

struct DispatchRule
    max_ext_50ma_atr::Float64
    min_adr20_pct::Float64
    min_liq_cr::Float64
    require_rvol::Bool
end

struct DispatchTable
    equity_aggressive::DispatchRule
    equity_selective::DispatchRule
    equity_defensive::DispatchRule
    etf_aggressive::DispatchRule
    etf_selective::DispatchRule
    etf_defensive::DispatchRule
    megacap_aggressive::DispatchRule
    megacap_selective::DispatchRule
    megacap_defensive::DispatchRule
end

struct Charges
    brokerage_cnc_inr::Float64
    stt_buy_pct::Float64
    stt_sell_pct::Float64
    exchange_txn_pct::Float64
    sebi_pct::Float64
    stamp_buy_pct::Float64
    gst_pct::Float64
    dp_charge_per_sell_day_inr::Float64
    round_trip_stat_pct::Float64
end

struct EveningSettings
    min_coverage::Int
    chunk::Int
    max_candidates::Int
    yahoo_range::String
end

struct LiveSettings
    delay_label::String
    stale_after_minutes::Int
    skip_if_updated_within_minutes::Int
end

struct OutputFlags
    csv::Bool
    sheet_api::Bool
end

struct Outputs
    scan_candidates::OutputFlags
    market_diary::OutputFlags
    compute_status::OutputFlags
    live_quotes::OutputFlags
    eod_cache::OutputFlags
    backtests::OutputFlags
end

struct Benchmarks
    nifty::String
    equal_weight::String
    niftybees::String
end

struct TrackerConfig
    version::String
    timezone::String
    session::SessionWindow
    rules::Rules
    dispatch::DispatchTable
    charges::Charges
    evening::EveningSettings
    live::LiveSettings
    holidays::Vector{Date}
    scanner_symbols::Vector{String}
    sector_etfs::Vector{String}
    benchmarks::Benchmarks
    outputs::Outputs
end

const MaybeF64 = Union{Float64,Nothing}

"""One daily OHLCV bar. Missing Yahoo prints are dropped before a series is built."""
struct Bar
    date::Date
    open::Float64
    high::Float64
    low::Float64
    close::Float64
    volume::Float64
end

"""Contiguous daily series for one symbol. Arrays stay aligned and sorted by date."""
struct DailySeries
    symbol::String
    industry::String
    dates::Vector{Date}
    open::Vector{Float64}
    high::Vector{Float64}
    low::Vector{Float64}
    close::Vector{Float64}
    volume::Vector{Float64}
end

function DailySeries(symbol::AbstractString, industry::AbstractString, bars::Vector{Bar})
    n = length(bars)
    dates = Vector{Date}(undef, n)
    open = Vector{Float64}(undef, n)
    high = Vector{Float64}(undef, n)
    low = Vector{Float64}(undef, n)
    close = Vector{Float64}(undef, n)
    volume = Vector{Float64}(undef, n)
    @inbounds for i in 1:n
        b = bars[i]
        dates[i] = b.date
        open[i] = b.open
        high[i] = b.high
        low[i] = b.low
        close[i] = b.close
        volume[i] = b.volume
    end
    return DailySeries(
        String(symbol), String(industry), dates, open, high, low, close, volume
    )
end

Base.length(s::DailySeries) = length(s.close)

"""Intraday bar stamped in IST."""
struct IntradayBar
    timestamp::ZonedDateTime
    open::Float64
    high::Float64
    low::Float64
    close::Float64
    volume::Float64
end

struct IntradaySeries
    symbol::String
    bars::Vector{IntradayBar}
end

struct YahooQuote
    ltp::Union{Float64,Nothing}
    quote_time::Union{String,Nothing}
    day_high::Union{Float64,Nothing}
    day_low::Union{Float64,Nothing}
    prev_close::Union{Float64,Nothing}
    open::Union{Float64,Nothing}
    delay_seconds::Union{Int,Nothing}
end

function parse_regime(s::AbstractString)::RegimeValue
    t = strip(String(s))
    t == "Aggressive" && return Aggressive()
    t == "Selective" && return Selective()
    t == "Defensive" && return Defensive()
    return throw(ConfigError("Unknown regime: $t"))
end

regime_name(::Aggressive) = "Aggressive"
regime_name(::Selective) = "Selective"
regime_name(::Defensive) = "Defensive"

function asset_kind(category::AbstractString)::AssetKind
    occursin("ETF", category) && return EquityETF()
    occursin("MegaCap", category) && return MegaCapKind()
    return EquityKind()
end

function dispatch_rule(table::DispatchTable, kind::AssetKind, regime::Regime)::DispatchRule
    return _dispatch_rule(table, kind, regime)
end

_dispatch_rule(t::DispatchTable, ::EquityKind, ::Aggressive) = t.equity_aggressive
_dispatch_rule(t::DispatchTable, ::EquityKind, ::Selective) = t.equity_selective
_dispatch_rule(t::DispatchTable, ::EquityKind, ::Defensive) = t.equity_defensive
_dispatch_rule(t::DispatchTable, ::EquityETF, ::Aggressive) = t.etf_aggressive
_dispatch_rule(t::DispatchTable, ::EquityETF, ::Selective) = t.etf_selective
_dispatch_rule(t::DispatchTable, ::EquityETF, ::Defensive) = t.etf_defensive
_dispatch_rule(t::DispatchTable, ::MegaCapKind, ::Aggressive) = t.megacap_aggressive
_dispatch_rule(t::DispatchTable, ::MegaCapKind, ::Selective) = t.megacap_selective
_dispatch_rule(t::DispatchTable, ::MegaCapKind, ::Defensive) = t.megacap_defensive

risk_pct(rules::Rules, ::Aggressive) = rules.risk_pct.Aggressive
risk_pct(rules::Rules, ::Selective) = rules.risk_pct.Selective
risk_pct(rules::Rules, ::Defensive) = rules.risk_pct.Defensive
risk_pct(rules::Rules) = risk_pct(rules, rules.active_regime)

function output_enabled(cfg::TrackerConfig, name::Symbol, channel::Symbol)::Bool
    flags = getfield(cfg.outputs, name)
    return channel === :csv ? flags.csv : flags.sheet_api
end
