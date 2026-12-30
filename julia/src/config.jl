"""Load `config/tracker.json` into a typed `TrackerConfig`. Thresholds are never hard-coded."""

const REPO_ROOT = normpath(joinpath(@__DIR__, "..", ".."))
const DEFAULT_CONFIG_PATH = joinpath(REPO_ROOT, "config", "tracker.json")

# Used only until the SHEET_ID Actions secret is set. Not stored in config files.
const SHEET_ID_FALLBACK = "1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0"

function _object(x)::JSON3.Object
    x isa JSON3.Object && return x
    return throw(ConfigError("Expected a JSON object, got $(typeof(x))"))
end

function _array(x)::JSON3.Array
    x isa JSON3.Array && return x
    return throw(ConfigError("Expected a JSON array, got $(typeof(x))"))
end

function _f64(x)::Float64
    x isa Bool && throw(ConfigError("Expected a number, got Bool"))
    x isa Number && return Float64(x)
    x isa AbstractString && return parse(Float64, x)
    return throw(ConfigError("Expected a number, got $(typeof(x))"))
end

function _int(x)::Int
    x isa Bool && throw(ConfigError("Expected an integer, got Bool"))
    x isa Integer && return Int(x)
    x isa Number && return Int(x)
    x isa AbstractString && return parse(Int, x)
    return throw(ConfigError("Expected an integer, got $(typeof(x))"))
end

function _bool(x)::Bool
    x isa Bool && return x
    x isa AbstractString && return lowercase(strip(String(x))) in ("true", "yes", "1")
    return throw(ConfigError("Expected a boolean, got $(typeof(x))"))
end

function _str(x)::String
    x isa AbstractString && return String(x)
    return throw(ConfigError("Expected a string, got $(typeof(x))"))
end

function _parse_hhmm(s::AbstractString)::Time
    parts = split(String(s), ':')
    length(parts) >= 2 || throw(ConfigError("Bad HH:MM value: $s"))
    return Time(_int(parts[1]), _int(parts[2]))
end

function _dispatch_rule_from(obj)::DispatchRule
    o = _object(obj)
    return DispatchRule(
        _f64(o.max_ext_50ma_atr),
        _f64(o.min_adr20_pct),
        _f64(o.min_liq_cr),
        _bool(o.require_rvol),
    )
end

function _output_flags(obj)::OutputFlags
    obj === nothing && return OutputFlags(true, true)
    o = _object(obj)
    csv = hasproperty(o, :csv) ? _bool(o.csv) : true
    sheet = hasproperty(o, :sheet_api) ? _bool(o.sheet_api) : true
    return OutputFlags(csv, sheet)
end

function load_config(path::AbstractString=DEFAULT_CONFIG_PATH)::TrackerConfig
    isfile(path) || throw(ConfigError("Config file missing: $path"))
    raw = _object(JSON3.read(read(path, String)))
    version = _str(raw.version)
    version == "v4.0.0" || throw(ConfigError("Unexpected config version: $version"))

    sess = _object(raw.session)
    session = SessionWindow(
        _parse_hhmm(_str(sess.open)),
        _parse_hhmm(_str(sess.close)),
        _parse_hhmm(_str(sess.orh_ready)),
    )

    rules_obj = _object(raw.rules)
    rp = _object(rules_obj.risk_pct)
    rules = Rules(
        RiskPercents(_f64(rp.Aggressive), _f64(rp.Selective), _f64(rp.Defensive)),
        _f64(rules_obj.lod_cap_atr),
        _f64(rules_obj.lod_cap_atr_strict),
        _f64(rules_obj.min_rvol),
        _f64(rules_obj.pvol_haircut),
        _int(rules_obj.session_minutes),
        _int(rules_obj.pvol_min_elapsed_minutes),
        _f64(rules_obj.nifty_extension_pause_atr),
        _int(rules_obj.max_new_entries_per_session),
        _f64(rules_obj.max_single_pos_pct),
        _f64(rules_obj.nifty_gap_caution),
        _int(rules_obj.stall_min_days),
        _f64(rules_obj.stall_max_r),
        _int(rules_obj.win_rate_audit_min_trades),
        _f64(rules_obj.win_rate_audit_threshold),
        _int(rules_obj.earnings_check_valid_trading_days),
        _f64(rules_obj.ticket_size_soft_cap_inr),
        _f64(rules_obj.capital_inr),
        parse_regime(_str(rules_obj.active_regime)),
    )

    d = _object(raw.dispatch)
    dispatch = DispatchTable(
        _dispatch_rule_from(d["Equity|Aggressive"]),
        _dispatch_rule_from(d["Equity|Selective"]),
        _dispatch_rule_from(d["Equity|Defensive"]),
        _dispatch_rule_from(d["ETF|Aggressive"]),
        _dispatch_rule_from(d["ETF|Selective"]),
        _dispatch_rule_from(d["ETF|Defensive"]),
        _dispatch_rule_from(d["MegaCap|Aggressive"]),
        _dispatch_rule_from(d["MegaCap|Selective"]),
        _dispatch_rule_from(d["MegaCap|Defensive"]),
    )

    ch = _object(raw.charges)
    charges = Charges(
        _f64(ch.brokerage_cnc_inr),
        _f64(ch.stt_buy_pct),
        _f64(ch.stt_sell_pct),
        _f64(ch.exchange_txn_pct),
        _f64(ch.sebi_pct),
        _f64(ch.stamp_buy_pct),
        _f64(ch.gst_pct),
        _f64(ch.dp_charge_per_sell_day_inr),
        _f64(ch.round_trip_stat_pct),
    )

    ev = _object(raw.evening)
    evening = EveningSettings(
        _int(ev.min_coverage), _int(ev.chunk), _int(ev.max_candidates), _str(ev.yahoo_range)
    )
    lv = _object(raw.live)
    live = LiveSettings(
        _str(lv.delay_label),
        _int(lv.stale_after_minutes),
        _int(lv.skip_if_updated_within_minutes),
    )

    holidays = Date[_parse_iso_date(_str(h)) for h in _array(raw.holidays)]
    scanner = String[_str(s) for s in _array(raw.scanner_symbols)]
    sectors = String[_str(s) for s in _array(raw.sector_etfs)]
    bm = _object(raw.benchmarks)
    benchmarks = Benchmarks(_str(bm.nifty), _str(bm.equal_weight), _str(bm.niftybees))

    outs = _object(raw.outputs)
    outputs = Outputs(
        _output_flags(outs.scan_candidates),
        _output_flags(outs.market_diary),
        _output_flags(outs.compute_status),
        _output_flags(outs.live_quotes),
        _output_flags(outs.eod_cache),
        _output_flags(outs.backtests),
    )

    return TrackerConfig(
        version,
        _str(raw.timezone),
        session,
        rules,
        dispatch,
        charges,
        evening,
        live,
        holidays,
        scanner,
        sectors,
        benchmarks,
        outputs,
    )
end

function _parse_iso_date(s::AbstractString)::Date
    text = String(s)
    return Date(text[1:min(10, lastindex(text))])
end

function tracker_sheet_id(cfg::Union{TrackerConfig,Nothing}=nothing)::String
    for name in ("SHEET_ID", "GOOGLE_SHEET_ID")
        env = strip(get(ENV, name, ""))
        isempty(env) || return env
    end
    if !isempty(SHEET_ID_FALLBACK)
        return SHEET_ID_FALLBACK
    end
    return throw(ConfigError("Tracker sheet id is missing. Set SHEET_ID."))
end
