"""
Configuration types and loaders for the Jeff Sun NSE trading system.
Reads the repository's canonical `config/tracker.json` and `config/nifty500.csv`
without changing any trading thresholds.
"""

struct SessionConfig
    open::String
    close::String
    orh_ready::String
end

struct RulesConfig
    risk_pct::Dict{String, Float64}
    lod_cap_atr::Float64
    lod_cap_atr_strict::Float64
    rvol_lookback::Int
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
    active_regime::String
end

struct DispatchRule
    max_ext_50ma_atr::Float64
    min_adr20_pct::Float64
    min_liq_cr::Float64
    require_rvol::Bool
end

struct ChargesConfig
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

struct EveningConfig
    min_coverage::Int
    chunk::Int
    max_candidates::Int
    yahoo_range::String
    exclude_industries::Vector{String}
end

struct LiveConfig
    delay_label::String
    stale_after_minutes::Int
    skip_if_updated_within_minutes::Int
end

struct BenchmarksConfig
    nifty::String
    equal_weight::String
    niftybees::String
end

struct TrackerConfig
    version::String
    timezone::String
    session::SessionConfig
    rules::RulesConfig
    dispatch::Dict{String, DispatchRule}
    charges::ChargesConfig
    evening::EveningConfig
    live::LiveConfig
    holidays::Vector{Date}
    scanner_symbols::Vector{String}
    sector_etfs::Vector{String}
    benchmarks::BenchmarksConfig
end

struct UniverseEntry
    symbol::String
    industry::String
end

const REPO_ROOT = normpath(joinpath(@__DIR__, "..", ".."))
const DEFAULT_CONFIG_PATH = joinpath(REPO_ROOT, "config", "jeff_original_guide.json")
const LEGACY_CONFIG_PATH = joinpath(REPO_ROOT, "config", "tracker.json")
const DEFAULT_UNIVERSE_PATH = joinpath(REPO_ROOT, "config", "nifty500.csv")

function _parse_iso_date(value)::Union{Date, Nothing}
    value isa Date && return value
    value isa DateTime && return Date(value)
    text = strip(string(value === nothing ? "" : value))
    isempty(text) && return nothing
    prefix = length(text) >= 10 ? text[1:10] : text
    for fmt in (dateformat"yyyy-mm-dd", dateformat"dd/mm/yyyy", dateformat"dd-mm-yyyy")
        try
            return Date(prefix, fmt)
        catch
        end
    end
    return nothing
end

"""
    load_config(path = DEFAULT_CONFIG_PATH) -> TrackerConfig

Load a tracker JSON config into strongly typed immutable structs.
Defaults to `config/jeff_original_guide.json` (Jeff Sun's original guide adapted to NSE);
pass `LEGACY_CONFIG_PATH` to load the v4.0.0 baseline `config/tracker.json`.
"""
function load_config(path::AbstractString = DEFAULT_CONFIG_PATH)::TrackerConfig
    raw = JSON.parsefile(path)
    sess = raw["session"]
    r = raw["rules"]
    ch = raw["charges"]
    ev = raw["evening"]
    lv = raw["live"]
    bm = raw["benchmarks"]

    risk_pct = Dict{String, Float64}(String(k) => Float64(v) for (k, v) in r["risk_pct"])
    dispatch = Dict{String, DispatchRule}(
        String(k) => DispatchRule(
            Float64(v["max_ext_50ma_atr"]),
            Float64(v["min_adr20_pct"]),
            Float64(v["min_liq_cr"]),
            Bool(v["require_rvol"]),
        )
        for (k, v) in raw["dispatch"]
    )
    holidays = Date[]
    for h in raw["holidays"]
        d = _parse_iso_date(h)
        d !== nothing && push!(holidays, d)
    end
    rvol_lb = haskey(r, "rvol_lookback") ? Int(r["rvol_lookback"]) : 20
    excl_ind = haskey(ev, "exclude_industries") ? [String(x) for x in ev["exclude_industries"]] : String[]

    return TrackerConfig(
        String(raw["version"]),
        String(raw["timezone"]),
        SessionConfig(String(sess["open"]), String(sess["close"]), String(sess["orh_ready"])),
        RulesConfig(
            risk_pct,
            Float64(r["lod_cap_atr"]),
            Float64(r["lod_cap_atr_strict"]),
            rvol_lb,
            Float64(r["min_rvol"]),
            Float64(r["pvol_haircut"]),
            Int(r["session_minutes"]),
            Int(r["pvol_min_elapsed_minutes"]),
            Float64(r["nifty_extension_pause_atr"]),
            Int(r["max_new_entries_per_session"]),
            Float64(r["max_single_pos_pct"]),
            Float64(r["nifty_gap_caution"]),
            Int(r["stall_min_days"]),
            Float64(r["stall_max_r"]),
            Int(r["win_rate_audit_min_trades"]),
            Float64(r["win_rate_audit_threshold"]),
            Int(r["earnings_check_valid_trading_days"]),
            Float64(r["ticket_size_soft_cap_inr"]),
            Float64(r["capital_inr"]),
            String(r["active_regime"]),
        ),
        dispatch,
        ChargesConfig(
            Float64(ch["brokerage_cnc_inr"]),
            Float64(ch["stt_buy_pct"]),
            Float64(ch["stt_sell_pct"]),
            Float64(ch["exchange_txn_pct"]),
            Float64(ch["sebi_pct"]),
            Float64(ch["stamp_buy_pct"]),
            Float64(ch["gst_pct"]),
            Float64(ch["dp_charge_per_sell_day_inr"]),
            Float64(ch["round_trip_stat_pct"]),
        ),
        EveningConfig(Int(ev["min_coverage"]), Int(ev["chunk"]), Int(ev["max_candidates"]), String(ev["yahoo_range"]), excl_ind),
        LiveConfig(String(lv["delay_label"]), Int(lv["stale_after_minutes"]), Int(lv["skip_if_updated_within_minutes"])),
        holidays,
        [String(s) for s in raw["scanner_symbols"]],
        [String(s) for s in raw["sector_etfs"]],
        BenchmarksConfig(String(bm["nifty"]), String(bm["equal_weight"]), String(bm["niftybees"])),
    )
end

"""
    dispatch_rule(cfg, category; regime = cfg.rules.active_regime) -> DispatchRule

Look up the regime dispatch gate for an asset category (`Equity`, `ETF`, or `MegaCap`).
"""
function dispatch_rule(cfg::TrackerConfig, category::AbstractString; regime::AbstractString = cfg.rules.active_regime)::DispatchRule
    kind = occursin("ETF", category) ? "ETF" : (occursin("MegaCap", category) ? "MegaCap" : "Equity")
    key = "$(kind)|$(regime)"
    return get(cfg.dispatch, key) do
        cfg.dispatch["Equity|$(regime)"]
    end
end

function _split_csv_line(line::AbstractString)::Vector{String}
    fields = String[]
    buf = IOBuffer()
    in_quotes = false
    chars = collect(line)
    i = 1
    while i <= length(chars)
        ch = chars[i]
        if in_quotes
            if ch == '"'
                if i < length(chars) && chars[i + 1] == '"'
                    write(buf, '"')
                    i += 1
                else
                    in_quotes = false
                end
            else
                write(buf, ch)
            end
        else
            if ch == '"'
                in_quotes = true
            elseif ch == ','
                push!(fields, String(take!(buf)))
            else
                write(buf, ch)
            end
        end
        i += 1
    end
    push!(fields, String(take!(buf)))
    return fields
end

"""
    load_universe(path = DEFAULT_UNIVERSE_PATH) -> Vector{UniverseEntry}

Load the Nifty 500 symbol/industry universe CSV.
"""
function load_universe(path::AbstractString = DEFAULT_UNIVERSE_PATH)::Vector{UniverseEntry}
    lines = readlines(path)
    isempty(lines) && return UniverseEntry[]
    out = UniverseEntry[]
    for (idx, raw_line) in enumerate(lines)
        line = chomp(raw_line)
        isempty(strip(line)) && continue
        idx == 1 && occursin("Symbol", line) && continue
        cols = _split_csv_line(line)
        length(cols) < 1 && continue
        sym = uppercase(strip(cols[1]))
        isempty(sym) && continue
        industry = length(cols) >= 2 ? strip(cols[2]) : ""
        push!(out, UniverseEntry(sym, isempty(industry) ? "Unclassified" : industry))
    end
    return out
end
