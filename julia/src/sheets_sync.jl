"""
Pure-Julia Google Sheets API v4 client (RS256 JWT via OpenSSL CLI + Base64 + HTTP.jl + JSON.jl).
- Zero Python dependencies, zero `gspread`, zero deprecated JSON packages.
- Hard runtime privacy guard refuses ANY write to `Trade Journal` or `AI Messages`.
- Gracefully skips when `GCP_SERVICE_ACCOUNT` or `TRACKER_SHEET_ID` is unset.
"""

const SHEETS_TOKEN_URL = "https://oauth2.googleapis.com/token"
const SHEETS_API_BASE = "https://sheets.googleapis.com/v4/spreadsheets"
const SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets"
const FORBIDDEN_WRITE_TABS = ("trade journal", "ai messages")

function _b64url(bytes::AbstractVector{UInt8})::String
    s = base64encode(bytes)
    s = replace(s, '+' => '-', '/' => '_')
    return rstrip(s, '=')
end

_b64url(str::AbstractString)::String = _b64url(Vector{UInt8}(codeunits(str)))

"""Refuse any Sheets API write targeting private user-owned tabs."""
function _assert_sheet_write_safe(range_str::AbstractString)
    low = lowercase(strip(range_str))
    for tab in FORBIDDEN_WRITE_TABS
        if startswith(low, tab) || startswith(low, "'" * tab)
            throw(ArgumentError("Refusing to write to protected tab in range '$(range_str)'"))
        end
    end
end

"""
    sign_rs256_jwt(service_account_json; now_epoch = floor(Int, time())) -> String

Build and RS256-sign a Google OAuth2 service-account JWT using `openssl dgst -sha256 -sign`.
Private key material is written only to a `0600` temp file and unconditionally deleted.
"""
function sign_rs256_jwt(
    sa_dict::AbstractDict;
    scope::AbstractString = SHEETS_SCOPE,
    aud::AbstractString = SHEETS_TOKEN_URL,
    now_epoch::Int = floor(Int, time()),
)::String
    client_email = String(sa_dict["client_email"])
    private_key = String(sa_dict["private_key"])

    header_json = JSON.json(Dict("alg" => "RS256", "typ" => "JWT"))
    claims_json = JSON.json(Dict(
        "iss" => client_email,
        "scope" => scope,
        "aud" => aud,
        "iat" => now_epoch,
        "exp" => now_epoch + 3600,
    ))
    signing_input = _b64url(header_json) * "." * _b64url(claims_json)

    return mktempdir() do dir
        chmod(dir, 0o700)
        key_path = joinpath(dir, "sa_key.pem")
        open(key_path, "w") do io
            write(io, private_key)
        end
        chmod(key_path, 0o600)
        sig_buf = IOBuffer()
        cmd = pipeline(`openssl dgst -sha256 -sign $(key_path) -binary`; stdin = IOBuffer(signing_input), stdout = sig_buf)
        run(cmd)
        return signing_input * "." * _b64url(take!(sig_buf))
    end
end

_is_retryable_status(status::Int)::Bool = status == 429 || (500 <= status <= 599)

function _http_with_retry(fn::F; max_retries::Int = 2, base_delay_s::Float64 = 1.0) where {F}
    attempt = 0
    while true
        attempt += 1
        try
            resp = fn()
            if _is_retryable_status(resp.status) && attempt <= max_retries
                sleep(base_delay_s * (2.0^(attempt - 1)))
                continue
            end
            return resp
        catch err
            if attempt <= max_retries && !(err isa SheetsAPIError)
                sleep(base_delay_s * (2.0^(attempt - 1)))
                continue
            end
            rethrow(err)
        end
    end
end

"""Exchange a signed service-account JWT for a short-lived Google OAuth2 access token."""
function fetch_sheets_access_token(sa_json::AbstractString; timeout::Int = 20)::String
    sa = JSON.parse(sa_json)
    jwt = sign_rs256_jwt(sa)
    body = "grant_type=" * HTTP.escapeuri("urn:ietf:params:oauth:grant-type:jwt-bearer") *
           "&assertion=" * HTTP.escapeuri(jwt)
    resp = _http_with_retry(() -> HTTP.post(
        SHEETS_TOKEN_URL,
        ["Content-Type" => "application/x-www-form-urlencoded"],
        body;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("oauth:token", resp.status, body_str))
    tok = JSON.parse(body_str)
    return String(tok["access_token"])
end

"""Read cell values from Google Sheets API v4 (read-only helper)."""
function sheets_read_values(
    token::AbstractString,
    sheet_id::AbstractString,
    range_str::AbstractString;
    timeout::Int = 25,
)::Vector{Vector{Any}}
    enc_range = HTTP.escapeuri(range_str)
    url = "$(SHEETS_API_BASE)/$(sheet_id)/values/$(enc_range)"
    resp = _http_with_retry(() -> HTTP.get(
        url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("values:get", resp.status, body_str))
    data = JSON.parse(body_str)
    raw = get(data, "values", Any[])
    return [Vector{Any}(r) for r in raw]
end

"""
    sheets_batch_update_values(token, sheet_id, updates; value_input_option = "RAW")

Atomically update multiple tab ranges in one Sheets API v4 `values:batchUpdate` call.
Refuses any write targeting `Trade Journal` or `AI Messages`.
"""
function sheets_batch_update_values(
    token::AbstractString,
    sheet_id::AbstractString,
    updates::AbstractVector{<:Pair{String, <:AbstractVector}};
    value_input_option::AbstractString = "RAW",
    timeout::Int = 30,
)
    isempty(updates) && return Dict("totalUpdatedCells" => 0)
    data = Vector{Dict{String, Any}}()
    for (rng, rows) in updates
        _assert_sheet_write_safe(rng)
        push!(data, Dict("range" => rng, "values" => rows))
    end
    payload = JSON.json(Dict("valueInputOption" => value_input_option, "data" => data))
    url = "$(SHEETS_API_BASE)/$(sheet_id)/values:batchUpdate"
    resp = _http_with_retry(() -> HTTP.post(
        url,
        [
            "Authorization" => "Bearer $(token)",
            "Content-Type" => "application/json",
        ],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    if resp.status >= 300
        throw(SheetsAPIError("values:batchUpdate", resp.status, body_str))
    end
    return JSON.parse(body_str)
end

_cell(x) = x === nothing ? "" : (x isa Float64 && !isfinite(x) ? "" : x)

"""
    build_config_export_rows(cfg; as_of_ist) -> Vector{Vector{Any}}

Single-source-of-truth rows for `Config_Export`, mirroring `config/jeff_original_guide.json`
so the private Sheet and GitHub repo thresholds can never drift.
"""
function build_config_export_rows(cfg::TrackerConfig; as_of_ist::AbstractString = format_ist(now_ist()))::Vector{Vector{Any}}
    r = cfg.rules
    eq_sel = dispatch_rule(cfg, "Equity"; regime = r.active_regime)
    one_r_inr = round(r.capital_inr * r.risk_pct[r.active_regime]; digits = 2)
    max_pos_inr = round(r.capital_inr * r.max_single_pos_pct; digits = 2)
    # Row 2 = header; Row 3 = schema_version; Row 4 = capital_inr; Row 11 = market_regime; Row 13 = lod_cap_atr_active (matches CI T35!)
    rows = Vector{Any}[
        Any["key", "value", "unit", "source_cell", "sheet_version", "as_of_ist"],
        Any["schema_version", cfg.version, "semver", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["capital_inr", r.capital_inr, "INR", "Dashboard & Sizing!B3", cfg.version, as_of_ist],
        Any["live_equity_inr", r.capital_inr, "INR", "Dashboard & Sizing!B3+F7", cfg.version, as_of_ist],
        Any["risk_pct_active", r.risk_pct[r.active_regime], "ratio", "Dashboard & Sizing!B4", cfg.version, as_of_ist],
        Any["max_single_pos_pct", r.max_single_pos_pct, "ratio", "Dashboard & Sizing!B5", cfg.version, as_of_ist],
        Any["max_new_entries_per_day", r.max_new_entries_per_session, "count", "Dashboard & Sizing!B6", cfg.version, as_of_ist],
        Any["risk_1r_inr", one_r_inr, "INR", "Dashboard & Sizing!B7", cfg.version, as_of_ist],
        Any["max_single_pos_inr", max_pos_inr, "INR", "Dashboard & Sizing!B8", cfg.version, as_of_ist],
        Any["market_regime", r.active_regime, "enum", "Dashboard & Sizing!B11", cfg.version, as_of_ist],
        Any["execution_mode", "9:45 AM ORH", "enum", "Dashboard & Sizing!B12", cfg.version, as_of_ist],
        Any["lod_cap_atr_active", r.lod_cap_atr, "xATR14", "Dashboard & Sizing!B13", cfg.version, as_of_ist],
        Any["strict_40_toggle", "OFF", "ON/OFF", "Dashboard & Sizing!B14", cfg.version, as_of_ist],
        Any["nifty_desc_channel", "NO", "YES/NO", "Dashboard & Sizing!B15", cfg.version, as_of_ist],
        Any["active_eq_max_ext_50ma_atr", eq_sel.max_ext_50ma_atr, "xATR14", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["active_eq_min_adr20_pct", eq_sel.min_adr20_pct / 100.0, "ratio", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["active_eq_min_liq_cr", eq_sel.min_liq_cr, "INR_Cr", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["active_eq_require_rvol", eq_sel.require_rvol ? 1 : 0, "bool", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["min_rvol_equities", r.min_rvol, "xAvgVol$(r.rvol_lookback)", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["earnings_check_valid_trading_days", r.earnings_check_valid_trading_days, "trading_days", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["round_trip_stat_pct", cfg.charges.round_trip_stat_pct, "ratio", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["rvol_lookback", r.rvol_lookback, "sessions", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["pvol_haircut", r.pvol_haircut, "ratio", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["nifty_extension_pause_atr", r.nifty_extension_pause_atr, "ATR", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["nifty_gap_caution", r.nifty_gap_caution, "ratio", "config/jeff_original_guide.json", cfg.version, as_of_ist],
        Any["exclude_industries", join(cfg.evening.exclude_industries, ","), "list", "config/jeff_original_guide.json", cfg.version, as_of_ist],
    ]
    return rows
end

"""
    ensure_sheet_tab!(token, sheet_id, tab_name; rows = 120, cols = 10) -> Bool

Ensure a non-protected tab exists via Google Sheets API v4 `spreadsheets:batchUpdate` (`addSheet`).
Returns `true` if newly created, `false` if it already existed.
"""
function ensure_sheet_tab!(
    token::AbstractString,
    sheet_id::AbstractString,
    tab_name::AbstractString;
    rows::Int = 120,
    cols::Int = 10,
    timeout::Int = 25,
)::Bool
    _assert_sheet_write_safe(tab_name)
    meta_url = "$(SHEETS_API_BASE)/$(sheet_id)?fields=sheets.properties.title"
    resp = HTTP.get(
        meta_url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = true,
    )
    meta = JSON.parse(String(resp.body))
    existing = Set{String}()
    for sh in get(meta, "sheets", Any[])
        props = get(sh, "properties", Dict())
        haskey(props, "title") && push!(existing, String(props["title"]))
    end
    tab_name in existing && return false

    payload = JSON.json(Dict(
        "requests" => [Dict(
            "addSheet" => Dict(
                "properties" => Dict(
                    "title" => tab_name,
                    "gridProperties" => Dict("rowCount" => rows, "columnCount" => cols),
                ),
            ),
        )],
    ))
    add_url = "$(SHEETS_API_BASE)/$(sheet_id):batchUpdate"
    r2 = HTTP.post(
        add_url,
        [
            "Authorization" => "Bearer $(token)",
            "Content-Type" => "application/json",
        ],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    )
    if r2.status >= 300
        throw(SheetsAPIError("addSheet:$(tab_name)", r2.status, String(r2.body)))
    end
    return true
end

const DEFAULT_SHEET_SCHEMA_PATH = joinpath(REPO_ROOT, "config", "sheet_schema.json")

struct SheetSchema
    version::String
    ranges::Dict{String, Any}
end

"""Load a named Google Sheet layout schema (`"v4"` or `"v5"`) from `config/sheet_schema.json`."""
function load_sheet_schema(version::AbstractString = "v4"; path::AbstractString = DEFAULT_SHEET_SCHEMA_PATH)::SheetSchema
    raw = JSON.parsefile(path)
    ver = isempty(strip(version)) ? String(raw["active_schema"]) : String(version)
    s = raw["schemas"][ver]
    return SheetSchema(String(s["version"]), Dict{String, Any}(String(k) => v for (k, v) in s["ranges"]))
end

"""
    format_queue_row(r::QueueRow) -> Vector{Any}

Exact 15-column layout matching `TODAY!A31:O31`:
`Symbol | Verdict | Qty | S1 | S2 | S3 (LoD) | T1 +2R | Kite Order Text | PVol | LoD% | LTP | Max Entry | Trigger (M30 ORH) | GTT Limit Cap | Updated (IST)`
"""
function format_queue_row(r::QueueRow)::Vector{Any}
    rd(x, d = 2) = isnothing(x) ? "" : (isfinite(x) ? round(x; digits = d) : "")
    return Any[
        r.symbol,
        r.verdict,
        isnothing(r.qty) ? "" : r.qty,
        rd(r.s1),
        rd(r.s2),
        rd(r.lod),
        rd(r.t1),
        r.kite_order,
        rd(r.pvol, 2),
        rd(r.lod_pct_atr, 3),
        rd(r.ltp),
        rd(r.max_entry),
        rd(r.trigger),
        rd(r.gtt_cap),
        r.run_ist,
    ]
end

_strip_exchange_suffix(sym::AbstractString)::String = uppercase(replace(strip(sym), r"\.(NS|BO)$" => ""))

function _resolve_cat(sym::AbstractString, cat::AbstractString, industry_map::AbstractDict{String, String})::String
    c = strip(cat)
    if isempty(c) || lowercase(c) in ("unclassified", "unknown", "equity")
        mapped = get(industry_map, sym, "")
        return isempty(strip(mapped)) ? c : strip(mapped)
    end
    return c
end

"""
    format_section_c_rows(scanner; symbol_order = String[], total_rows = 26, industry_map = Dict()) -> Vector{Vector{Any}}

Build ONE atomic, ticker-ordered 14-column matrix for `Scan Candidates!A71:N96`
padded with blank rows to `total_rows`, preventing ticker/metric misalignment forever.
Populates Col B (`Cat` / Industry) from `q.category` or `industry_map` fallback.
"""
function format_section_c_rows(
    scanner::AbstractVector{LiveQuote};
    symbol_order::AbstractVector{<:AbstractString} = String[],
    total_rows::Int = 26,
    industry_map::AbstractDict{String, String} = Dict{String, String}(),
)::Vector{Vector{Any}}
    by_sym = Dict{String, LiveQuote}(_strip_exchange_suffix(q.symbol) => q for q in scanner)
    ordered = LiveQuote[]
    seen = Set{String}()
    for raw_s in symbol_order
        s = _strip_exchange_suffix(raw_s)
        q = get(by_sym, s, nothing)
        if !isnothing(q) && !(s in seen)
            push!(ordered, q)
            push!(seen, s)
        end
    end
    for q in scanner
        s = _strip_exchange_suffix(q.symbol)
        if !(s in seen)
            push!(ordered, q)
            push!(seen, s)
        end
    end

    rows = Vector{Any}[]
    for q in ordered[1:min(total_rows, length(ordered))]
        sym = _strip_exchange_suffix(q.symbol)
        push!(rows, Any[
            sym, _resolve_cat(sym, q.category, industry_map), q.tier, q.stage2 ? "YES" : "NO",
            _cell(isnothing(q.ext_50) ? nothing : round(q.ext_50; digits = 3)),
            _cell(isnothing(q.adr20_pct) ? nothing : round(q.adr20_pct / 100.0; digits = 4)),
            _cell(isnothing(q.ret_1m_pct) ? nothing : round(q.ret_1m_pct / 100.0; digits = 4)),
            _cell(isnothing(q.off_52w_pct) ? nothing : round(q.off_52w_pct / 100.0; digits = 4)),
            _cell(isnothing(q.ltp) ? nothing : round(q.ltp; digits = 2)),
            _cell(isnothing(q.avg_rupee_cr) ? nothing : round(q.avg_rupee_cr; digits = 2)),
            _cell(isnothing(q.sma50) ? nothing : round(q.sma50; digits = 2)),
            _cell(isnothing(q.atr14) ? nothing : round(q.atr14; digits = 2)),
            _cell(isnothing(q.vars) ? nothing : round(q.vars; digits = 2)),
            _cell(isnothing(q.vars) ? nothing : round(q.vars; digits = 2)),
        ])
    end
    while length(rows) < total_rows
        push!(rows, Any["" for _ in 1:14])
    end
    return rows
end

"""
    build_watchlist_bucket_rows(conf; run_ist, industry_map = Dict()) -> Vector{Vector{Any}}

Rows for the dedicated non-overlapping `Watchlist_Buckets` (v4) / `Watchlist_Feed` (v5) tab.
Strips `.NS`/`.BO` suffixes and backfills `Unclassified` industries from `industry_map`.
"""
function build_watchlist_bucket_rows(
    conf::ConfluenceReport;
    run_ist::AbstractString = format_ist(now_ist()),
    industry_map::AbstractDict{String, String} = Dict{String, String}(),
    sector_alerts::AbstractDict{String, SectorExtensionAlert} = Dict{String, SectorExtensionAlert}(),
)::Vector{Vector{Any}}
    rows = Vector{Any}[
        Any["Bucket", "Symbol / Theme", "Industry", "Hits", "ThemeRank", "Score / RS_STS", "Anti-Chase / Breadth", "Updated (IST)"],
    ]
    resolve_ind(sym, ind) = begin
        if isempty(strip(ind)) || lowercase(strip(ind)) == "unclassified"
            mapped = get(industry_map, sym, "")
            return isempty(strip(mapped)) ? "Unclassified" : mapped
        end
        return ind
    end
    for (lbl, lst) in (
        ("FOCUS (<=5)", conf.focus),
        ("EPISODIC PIVOT", conf.episodic_pivots[1:min(15, end)]),
        ("STALKING", conf.stalking[1:min(40, end)]),
    )
        for c in lst
            clean_sym = _strip_exchange_suffix(c.symbol)
            ind = resolve_ind(clean_sym, c.industry)
            tags = String[]
            "HighADR_InsideDay" in c.screen_hits && push!(tags, "ID")
            "PEG_Delayed" in c.screen_hits && push!(tags, "PEG")
            sa = get(sector_alerts, ind, nothing)
            if !isnothing(sa) && sa.extended_caution
                push!(tags, @sprintf("SECT>%.0fx", sa.median_ext_50ma_atr))
            end
            ac_lbl = isempty(tags) ? c.anti_chase.label : "$(c.anti_chase.label) [$(join(tags, ","))]"
            push!(rows, Any[lbl, clean_sym, ind, c.screen_hit_count, c.theme_rs_rank, c.confluence_score, ac_lbl, run_ist])
        end
    end
    for t in conf.top_themes
        sa = get(sector_alerts, t.industry, nothing)
        caution_sfx = (!isnothing(sa) && sa.extended_caution) ? @sprintf(" ⚠%.1fxATR", sa.median_ext_50ma_atr) : ""
        push!(rows, Any["TOP 5 THEME", "#$(t.rank) $(t.industry)", "$(t.stocks) stk$(caution_sfx)", "", t.rank, _cell(t.rs_sts_pct), @sprintf("%.0f%% >50D | %.0f%% >20D", t.pct_gt_50dma, t.pct_gt_20dma), run_ist])
    end
    return rows
end

_prefix_range(prefix::AbstractString, n_rows::Int)::String = begin
    m = match(r"(\d+):[A-Z]+$", prefix)
    start_row = m === nothing ? 1 : parse(Int, m.captures[1])
    return "$(prefix)$(start_row + n_rows - 1)"
end

"""
    build_evening_sheet_updates(res, conf, metrics, cfg; ...)

Config-driven atomic `values:batchUpdate` payload (uses `config/sheet_schema.json`).
Never overwrites 9:45 Queue `TODAY!A32:O46`, `Trade Journal`, `AI Messages`, or `Focus & Watchlist`.
"""
function build_evening_sheet_updates(
    res::EveningResult,
    conf::ConfluenceReport,
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    run_ist::AbstractString = format_ist(now_ist()),
    rule_coverage_label::AbstractString = "54/54 (100%)",
    provider_statuses::Vector{ProviderStatus} = ProviderStatus[],
    include_bucket_tab::Bool = false,
    industry_map::AbstractDict{String, String} = Dict{String, String}(),
    schema::SheetSchema = load_sheet_schema("v4"),
)::Vector{Pair{String, Vector{Vector{Any}}}}
    rg = schema.ranges
    updates = Pair{String, Vector{Vector{Any}}}[]

    # 1. Scan Candidates (Section A: confluence-ranked | Section B: Top themes | Section Z: screen flags)
    sc_meta = Vector{Any}[
        Any["Data As-Of", string(res.as_of), "Run Time (IST)", run_ist, "Universe Coverage", "$(res.valid_n)/$(res.universe_n)", "Active Regime", res.regime, "Engine", "JeffSunNSE.jl $(cfg.version)"],
    ]
    push!(updates, String(rg["scan_meta"]) => sc_meta)

    sect_alerts = Dict(a.industry => a for a in compute_sector_extension_alerts(metrics, cfg))
    conf_by_sym = Dict(_strip_exchange_suffix(c.symbol) => c for c in conf.ranked_candidates)

    cand_rows = Vector{Any}[]
    for c in res.candidates
        clean_sym = _strip_exchange_suffix(c.symbol)
        tags = String[]
        cc = get(conf_by_sym, clean_sym, nothing)
        if !isnothing(cc)
            "HighADR_InsideDay" in cc.screen_hits && push!(tags, "ID")
            "PEG_Delayed" in cc.screen_hits && push!(tags, "PEG")
        end
        sa = get(sect_alerts, c.industry, nothing)
        if !isnothing(sa) && sa.extended_caution
            push!(tags, @sprintf("SECT>%.0fx", sa.median_ext_50ma_atr))
        end
        note_str = isempty(tags) ? c.ticket_note : "$(c.ticket_note) [$(join(tags, ","))]"
        push!(cand_rows, Any[
            c.rank, clean_sym, c.industry, round(c.close; digits = 2),
            round(c.adr20_pct / 100.0; digits = 4), round(c.atr14; digits = 2),
            @sprintf("%.2fx", c.ext_50ma_atr), round(c.avg_to_cr; digits = 1),
            isnothing(c.rvol20) ? "" : @sprintf("%.2fx", c.rvol20),
            isnothing(c.rs_1m_vs_nifty) ? "" : round(c.rs_1m_vs_nifty / 100.0; digits = 4),
            isnothing(c.ret_3m_pct) ? "" : round(c.ret_3m_pct / 100.0; digits = 4),
            isnothing(c.off_52w_high_pct) ? "" : round(c.off_52w_high_pct / 100.0; digits = 4),
            note_str, "Julia EOD $(res.as_of)",
        ])
    end
    !isempty(cand_rows) && push!(updates, _prefix_range(String(rg["scan_candidates_prefix"]), length(cand_rows)) => cand_rows)

    theme_rows = Vector{Any}[]
    for t in conf.all_themes[1:min(60, length(conf.all_themes))]
        push!(theme_rows, Any[
            t.rank, t.industry, t.stocks, t.pct_gt_50dma / 100.0, t.pct_gt_20dma / 100.0,
            _cell(isnothing(t.med_1m_ret) ? nothing : t.med_1m_ret / 100.0),
            _cell(isnothing(t.med_3m_ret) ? nothing : t.med_3m_ret / 100.0),
            _cell(t.rs_sts_pct), _cell(t.rs_thrust),
            isnothing(t.rs_sts_pct) ? "" : t.rank, # CI T48: Rank count == numeric RS_STS% count
        ])
    end
    while length(theme_rows) < 60
        push!(theme_rows, Any["" for _ in 1:10])
    end
    push!(updates, String(rg["scan_themes"]) => theme_rows)

    flag_rows = [Any[c.screens.r84, c.screens.r90, c.screens.r95, c.screens.r85] for c in res.candidates]
    !isempty(flag_rows) && push!(updates, _prefix_range(String(rg["scan_flags_prefix"]), length(flag_rows)) => flag_rows)

    # 2. Config_Export / Settings
    cfg_rows = build_config_export_rows(cfg; as_of_ist = run_ist)
    push!(updates, _prefix_range(String(rg["config_export_prefix"]), length(cfg_rows)) => cfg_rows)

    # 3. Compute_Status (includes provider telemetry summary)
    status_str = isempty(res.failed) ? "OK" : "PARTIAL"
    prov_summary = isempty(provider_statuses) ? "" :
                   " | " * join(["$(p.provider):$(p.status)" for p in provider_statuses], " ")
    push!(updates, String(rg["compute_status_evening"]) => Vector{Any}[
        Any["evening", run_ist, status_str, "Coverage $(res.valid_n)/$(res.universe_n) | cand $(length(res.candidates)) | Focus $(length(conf.focus)) | Stalk $(length(conf.stalking)) | EP $(length(conf.episodic_pivots))$(prov_summary)", "EOD Yahoo + Bhavcopy/Screener.in/Chartink", cfg.version],
    ])

    # 4. EOD_Cache (skipped cleanly on v5 when eod_cache_prefix is empty; full cache lives on data branch)
    if !isempty(String(get(rg, "eod_cache_meta", "")))
        push!(updates, String(rg["eod_cache_meta"]) => Vector{Any}[
            Any["Updated (IST)", run_ist, "Data As-Of", string(res.as_of), "Coverage", "$(res.valid_n)/$(res.universe_n)"],
        ])
    end
    eod_pfx = String(get(rg, "eod_cache_prefix", ""))
    if !isempty(eod_pfx)
        eod_rows = Vector{Any}[Any["Symbol", "Industry", "Date", "Close", "ADR20%", "ATR14", "Ext50MA", "AvgTO_Cr", "Stage2"]]
        for m in metrics[1:min(500, length(metrics))]
            push!(eod_rows, Any[
                _strip_exchange_suffix(m.symbol), m.industry, string(m.date), round(m.close; digits = 2),
                _cell(isnothing(m.adr20_pct) ? nothing : round(m.adr20_pct; digits = 2)),
                _cell(isnothing(m.atr14) ? nothing : round(m.atr14; digits = 2)),
                _cell(isnothing(m.ext_50ma_atr) ? nothing : round(m.ext_50ma_atr; digits = 2)),
                _cell(isnothing(m.avg_to_cr) ? nothing : round(m.avg_to_cr; digits = 1)),
                m.stage2 ? "YES" : "NO",
            ])
        end
        push!(updates, "$(eod_pfx)$(3 + length(eod_rows))" => eod_rows)
    end

    # 5. CSV Data mirror (skipped cleanly on v5 when retired)
    if !isempty(String(get(rg, "csv_data_status", "")))
        push!(updates, String(rg["csv_data_status"]) => Vector{Any}[Any["evening", run_ist, status_str, res.notes]])
    end
    if !isempty(String(get(rg, "csv_data_diary", "")))
        push!(updates, String(rg["csv_data_diary"]) => Vector{Any}[Any[string(res.as_of), _cell(res.nifty_close), res.regime, res.pct20, res.nh_52w, res.nl_52w]])
    end

    # 6. Dashboard & Sizing snapshot strip
    push!(updates, String(rg["dashboard_snapshot"]) => Vector{Any}[
        Any["$(cfg.version) | Rules $(rule_coverage_label)"],
        Any["$(res.regime) | $(cfg.session.orh_ready) IST ORH"],
        Any["$(round(Int, cfg.rules.lod_cap_atr * 100))% (Strict=$(round(Int, cfg.rules.lod_cap_atr_strict * 100))%)"],
    ])

    # 7. TODAY non-overlapping status + clean TOP 5 THEMES header (A47:G47) + strip (A48:G52)!
    #    Replaces stale orphan row at A47:G47 with ZERO row shifts above row 47!
    push!(updates, String(rg["today_status"]) => Vector{Any}[
        Any["Status", "Evening EOD written $(run_ist)", "Last update (IST)", run_ist],
    ])
    push!(updates, String(rg["today_themes_header"]) => Vector{Any}[
        Any["TOP 5 THEMES", "Industry", "Cluster", "% > 50-DMA", "% > 20-DMA", "RS_STS%", "Med 1M%"],
    ])
    theme_strip = Vector{Any}[]
    for i in 1:5
        if i <= length(conf.top_themes)
            t = conf.top_themes[i]
            sa = get(sect_alerts, t.industry, nothing)
            caution_sfx = (!isnothing(sa) && sa.extended_caution) ? @sprintf(" ⚠%.1fx", sa.median_ext_50ma_atr) : ""
            push!(theme_strip, Any[
                "TOP #$(i)", t.industry, "$(t.stocks) stk$(caution_sfx)",
                @sprintf("%.0f%% >50D", t.pct_gt_50dma),
                @sprintf("%.0f%% >20D", t.pct_gt_20dma),
                _cell(t.rs_sts_pct),
                _cell(isnothing(t.med_1m_ret) ? nothing : round(t.med_1m_ret; digits = 1)),
            ])
        else
            push!(theme_strip, Any["", "", "", "", "", "", ""])
        end
    end
    push!(updates, String(rg["today_themes"]) => theme_strip)

    # Refresh cosmetic v5 version labels (System_CI!F2 auto-updates Settings!I2 and Settings!F14 formulas)
    if schema.version == "v5.0.1"
        push!(updates, "'TODAY'!A20:A20" => Vector{Any}[Any["NEW-RISK GATES ($(schema.version))"]])
        push!(updates, "'TODAY'!A29:A29" => Vector{Any}[Any["9:45 QUEUE — $(schema.version) (GitHub computes verdict, sizing and stops; unified single queue)"]])
        push!(updates, "'System_CI'!F2:F2" => Vector{Any}[Any[schema.version]])
    end

    # Dedicated Watchlist_Buckets / Watchlist_Feed tab (clean tickers + backfilled industries!)
    if include_bucket_tab
        b_rows = build_watchlist_bucket_rows(conf; run_ist = run_ist, industry_map = industry_map, sector_alerts = sect_alerts)
        while length(b_rows) < 70
            push!(b_rows, Any["" for _ in 1:8])
        end
        push!(updates, "$(rg["watchlist_buckets_prefix"])$(length(b_rows))" => b_rows)
    end

    # 8. Jeff Sun Guide / Rules & Guide rule-coverage status inside existing A:G grid
    push!(updates, String(rg["guide_status"]) => Vector{Any}[
        Any["Covered in tracker? (Auto: $(rule_coverage_label) | Synced $(run_ist))"],
    ])

    return updates
end

"""
    build_live_sheet_updates(payload, cfg; window, closing_cues, queue_rows, symbol_order, schema)

Config-driven atomic `values:batchUpdate` payload for `live.yml`.
- Writes atomic ticker-ordered 26-row matrix to `Scan Candidates!A71:N96` (Section C — zero misalignment!).
- Writes full padded 15×15 Queue grid to `TODAY!A32:O46`.
- Writes `Nifty Gap at Open` to `TODAY!D25` (mirrored on `Dashboard & Sizing!B66`).
Never touches `Trade Journal`, `AI Messages`, or `Focus & Watchlist`.
"""
function build_live_sheet_updates(
    payload::LivePayload,
    cfg::TrackerConfig;
    window::AbstractString = "INTRADAY",
    closing_cues::Vector{ClosingWindowCue} = ClosingWindowCue[],
    queue_rows::Vector{QueueRow} = QueueRow[],
    symbol_order::AbstractVector{<:AbstractString} = cfg.scanner_symbols,
    industry_map::AbstractDict{String, String} = Dict{String, String}(),
    schema::SheetSchema = load_sheet_schema("v4"),
)::Vector{Pair{String, Vector{Vector{Any}}}}
    rg = schema.ranges
    updates = Pair{String, Vector{Vector{Any}}}[]
    n_focus = count(q -> q.tier == "FOCUS READY", payload.scanner)
    n_stalk = count(q -> q.tier == "STALK", payload.scanner)
    n_auto = count(q -> q.tier == "AUTO-PASS", payload.scanner)
    n_s2 = count(q -> q.stage2, payload.scanner)

    push!(updates, String(rg["live_scanner_header"]) => Vector{Any}[
        Any["FOCUS READY:", n_focus, "STALK:", n_stalk, "AUTO-PASS:", n_auto, "STAGE 2: $(n_s2)", "TRACKED: $(length(payload.scanner))"],
    ])
    live_rows = Vector{Any}[]
    for q in payload.scanner[1:min(36, length(payload.scanner))]
        sym = _strip_exchange_suffix(q.symbol)
        push!(live_rows, Any[
            sym, _resolve_cat(sym, q.category, industry_map), q.tier, q.stage2 ? "YES" : "NO",
            _cell(isnothing(q.ext_50) ? nothing : round(q.ext_50; digits = 3)),
            _cell(isnothing(q.adr20_pct) ? nothing : round(q.adr20_pct / 100.0; digits = 4)),
            _cell(isnothing(q.ret_1m_pct) ? nothing : round(q.ret_1m_pct / 100.0; digits = 4)),
            _cell(isnothing(q.off_52w_pct) ? nothing : round(q.off_52w_pct / 100.0; digits = 4)),
            _cell(isnothing(q.ltp) ? nothing : round(q.ltp; digits = 2)),
            _cell(isnothing(q.avg_rupee_cr) ? nothing : round(q.avg_rupee_cr; digits = 2)),
            _cell(isnothing(q.sma50) ? nothing : round(q.sma50; digits = 2)),      # Col K: 50-DMA
            _cell(isnothing(q.atr14) ? nothing : round(q.atr14; digits = 2)),      # Col L: ATR(14) (CI T24!)
            _cell(isnothing(q.vars) ? nothing : round(q.vars; digits = 2)),        # Col M: VARS
            _cell(isnothing(q.vars) ? nothing : round(q.vars; digits = 2)),        # Col N: VARS vs Nifty (Approx)
        ])
    end
    !isempty(live_rows) && push!(updates, "$(rg["live_scanner_prefix"])$(2 + length(live_rows))" => live_rows)

    # Atomic whole-range write for Scan Candidates Section C (A71:N96) — ticker + Cat + metrics always aligned!
    sec_c_rows = format_section_c_rows(
        payload.scanner;
        symbol_order = symbol_order,
        total_rows = Int(rg["section_c_rows"]),
        industry_map = industry_map,
    )
    push!(updates, String(rg["section_c"]) => sec_c_rows)

    push!(updates, String(rg["compute_status_live"]) => Vector{Any}[
        Any["live", payload.run_ist, payload.status, "$(window) | $(length(payload.scanner)) syms | q=$(length(queue_rows)) | fail $(length(payload.failed)) | cues $(length(closing_cues))", payload.delay_label, cfg.version],
    ])
    push!(updates, String(rg["today_status"]) => Vector{Any}[
        Any["Status", "Live [$(window)] $(payload.status) — $(payload.run_ist)", "Last update (IST)", payload.run_ist],
    ])
    if !isnothing(payload.nifty_ext)
        push!(updates, String(rg["today_nifty_ext"]) => Vector{Any}[Any[round(payload.nifty_ext; digits = 3)]])
    end
    if !isnothing(payload.nifty_gap)
        gap_pct_str = @sprintf("%+.2f%%", payload.nifty_gap * 100.0)
        gap_label = payload.nifty_gap_caution ? "CAUTION: $(gap_pct_str) (>1.5%)" : gap_pct_str
        push!(updates, String(rg["today_nifty_gap"]) => Vector{Any}[Any[gap_label]])
        push!(updates, String(rg["dashboard_nifty_gap"]) => Vector{Any}[Any[gap_label]])
    end

    # Clean 15-column 9:45 Queue written to TODAY!A32:O46 (padded to ALL 15 rows -> zero stale cells in H:O!)
    q_grid = Vector{Any}[]
    for r in queue_rows[1:min(15, length(queue_rows))]
        push!(q_grid, format_queue_row(r))
    end
    while length(q_grid) < 15
        push!(q_grid, Any["" for _ in 1:15])
    end
    push!(updates, String(rg["today_queue"]) => q_grid)

    if !isempty(closing_cues)
        cue_rows = Vector{Any}[Any["Symbol", "Days", "15:05 IST Exit Cue", "Reason", "LTP", "10-DMA", "20-DMA"]]
        for c in closing_cues
            push!(cue_rows, Any[
                _strip_exchange_suffix(c.symbol), c.days_held, c.action, c.reason,
                _cell(isnothing(c.ltp) ? nothing : round(c.ltp; digits = 2)),
                _cell(isnothing(c.sma10) ? nothing : round(c.sma10; digits = 2)),
                _cell(isnothing(c.sma20) ? nothing : round(c.sma20; digits = 2)),
            ])
        end
        push!(updates, "$(rg["today_exit_cues_prefix"])$(6 + length(cue_rows))" => cue_rows)
    end
    return updates
end

"""Check whether a Google Sheets `Market Diary!A` cell (ISO string, formatted date, or serial) matches `target`."""
function _market_diary_date_matches(cell_val, target::Date)::Bool
    cell_val === nothing && return false
    if cell_val isa Real
        return Int(round(Float64(cell_val))) == Dates.value(target - Date(1899, 12, 30))
    end
    s = strip(string(cell_val))
    isempty(s) && return false
    target_iso = string(target)
    occursin(target_iso, s) && return true
    parsed = _parse_iso_date(s)
    parsed !== nothing && return parsed == target
    try
        ser = parse(Float64, s)
        return Int(round(ser)) == Dates.value(target - Date(1899, 12, 30))
    catch
    end
    for fmt in (dateformat"d-u-Y", dateformat"dd-u-Y", dateformat"d-u-y", dateformat"dd-u-y", dateformat"d u Y")
        try
            return Date(s, fmt) == target
        catch
        end
    end
    return false
end

"""
    build_market_diary_row_update(existing, res; breadth_source) -> NamedTuple

Pure planner for `Market Diary!A:K`: uses `value_input_option = "USER_ENTERED"` so Column A
becomes a real Sheets date serial (required by `TODAY!B24`'s `MAX(FILTER(...))` formula).
"""
function build_market_diary_row_update(
    existing::AbstractVector{<:AbstractVector},
    res::EveningResult;
    breadth_source::AbstractString = "All-India NSE+BSE Bhavcopy + Yahoo (n=$(res.valid_n)/$(res.universe_n))",
)
    target_iso = string(res.as_of)
    streak_cell = _cell(res.nifty_streak)
    for (idx, row) in enumerate(existing)
        if !isempty(row) && _market_diary_date_matches(row[1], res.as_of)
            rnum = 2 + idx
            # Re-write Col A with USER_ENTERED alongside I:K so any legacy string date converts to a real serial!
            updates = Pair{String, Vector{Vector{Any}}}[
                "'Market Diary'!A$(rnum):A$(rnum)" => Vector{Any}[Any[target_iso]],
                "'Market Diary'!I$(rnum):K$(rnum)" => Vector{Any}[Any[breadth_source, res.notes, streak_cell]],
            ]
            return (appended = false, row = rnum, value_input_option = "USER_ENTERED", updates = updates)
        end
    end
    next_row = 3 + length(existing)
    row_vals = Any[
        target_iso, _cell(res.nifty_close), res.regime, round(res.pct20 / 100.0; digits = 4),
        res.nh_52w, res.nl_52w, res.nh_52w - res.nl_52w, _cell(res.ew_ratio),
        breadth_source, res.notes, streak_cell,
    ]
    return (
        appended = true,
        row = next_row,
        value_input_option = "USER_ENTERED",
        updates = Pair{String, Vector{Vector{Any}}}["'Market Diary'!A$(next_row):K$(next_row)" => Vector{Any}[row_vals]],
    )
end

"""
    append_market_diary_if_new(token, sheet_id, res; breadth_source = ...) -> Bool

Append a new row to `Market Diary!A:K` with `valueInputOption=USER_ENTERED` so Column A stores
a true Google Sheets date serial (ensuring `TODAY!B24` resolves the latest session date).
If `res.as_of` already exists, refreshes Col A (serial conversion) + Col I:K in place.
"""
function append_market_diary_if_new(
    token::AbstractString,
    sheet_id::AbstractString,
    res::EveningResult;
    breadth_source::AbstractString = "All-India NSE+BSE Bhavcopy + Yahoo (n=$(res.valid_n)/$(res.universe_n))",
    schema::SheetSchema = load_sheet_schema("v4"),
)::Bool
    existing = sheets_read_values(token, sheet_id, String(schema.ranges["market_diary_read"]))
    plan = build_market_diary_row_update(existing, res; breadth_source = breadth_source)
    sheets_batch_update_values(token, sheet_id, plan.updates; value_input_option = plan.value_input_option)
    return plan.appended
end

"""
    build_focus_industry_backfill_updates(focus_rows, industry_map; sheet_name = "Focus & Watchlist", start_row = 3)

Strictly targets ONLY blank `M{row}` (`Industry (NSE)`) cells on `Focus & Watchlist` when
`industry_map` contains a verified non-`Unclassified` industry for ticker `A{row}`.
Never overwrites existing manual industries or any other column on `Focus & Watchlist`.
"""
function build_focus_industry_backfill_updates(
    focus_rows::AbstractVector{<:AbstractVector},
    industry_map::AbstractDict{String, String};
    sheet_name::AbstractString = "Focus & Watchlist",
    start_row::Int = 3,
)::Vector{Pair{String, Vector{Vector{Any}}}}
    updates = Pair{String, Vector{Vector{Any}}}[]
    for (idx, row) in enumerate(focus_rows)
        isempty(row) && continue
        raw_sym = strip(string(row[1]))
        (isempty(raw_sym) || startswith(lowercase(raw_sym), "total")) && continue
        existing_ind = length(row) >= 13 ? strip(string(row[13])) : ""
        (!isempty(existing_ind) && lowercase(existing_ind) != "unclassified") && continue
        sym = _strip_exchange_suffix(raw_sym)
        mapped = get(industry_map, sym, "")
        (isempty(strip(mapped)) || lowercase(strip(mapped)) == "unclassified") && continue
        rnum = start_row + idx - 1
        push!(updates, "'$(sheet_name)'!M$(rnum):M$(rnum)" => Vector{Any}[Any[strip(mapped)]])
    end
    return updates
end

"""Read `Focus & Watchlist!A3:M7` and backfill ONLY blank `Industry (NSE)` cells in Column M."""
function backfill_focus_industries!(
    token::AbstractString,
    sheet_id::AbstractString,
    industry_map::AbstractDict{String, String};
    sheet_name::AbstractString = "Focus & Watchlist",
    row_range::AbstractString = "A3:M7",
    start_row::Int = 3,
)::Int
    isempty(industry_map) && return 0
    rows = sheets_read_values(token, sheet_id, "'$(sheet_name)'!$(row_range)")
    updates = build_focus_industry_backfill_updates(rows, industry_map; sheet_name = sheet_name, start_row = start_row)
    isempty(updates) && return 0
    sheets_batch_update_values(token, sheet_id, updates; value_input_option = "USER_ENTERED")
    return length(updates)
end

"""Execute structural Google Sheets API v4 `spreadsheets:batchUpdate` requests (tabs, ordering, formatting)."""
function sheets_apply_batch_requests(
    token::AbstractString,
    sheet_id::AbstractString,
    requests::AbstractVector;
    timeout::Int = 45,
)
    isempty(requests) && return Dict("replies" => Any[])
    url = "$(SHEETS_API_BASE)/$(sheet_id):batchUpdate"
    payload = JSON.json(Dict("requests" => requests))
    resp = HTTP.post(
        url,
        [
            "Authorization" => "Bearer $(token)",
            "Content-Type" => "application/json",
        ],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    )
    body_str = String(resp.body)
    if resp.status >= 300
        throw(SheetsAPIError("spreadsheets:batchUpdate", resp.status, body_str))
    end
    return JSON.parse(body_str)
end

"""
    sync_to_google_sheets(updates; sa_json, sheet_id, dry_run = false, value_input_option = "RAW") -> NamedTuple

Safely execute a `values:batchUpdate` call using `GCP_SERVICE_ACCOUNT` + `TRACKER_SHEET_ID`.
Returns `(ok, status, updated_cells, message)` and never crashes CI when credentials are absent.
"""
function sync_to_google_sheets(
    updates::AbstractVector{<:Pair{String, <:AbstractVector}};
    sa_json::AbstractString = get(ENV, "GCP_SERVICE_ACCOUNT", ""),
    sheet_id::AbstractString = get(ENV, "TRACKER_SHEET_ID", ""),
    dry_run::Bool = false,
    value_input_option::AbstractString = "RAW",
)
    # Always enforce privacy guard even in dry-run!
    for (rng, _) in updates
        _assert_sheet_write_safe(rng)
    end
    if dry_run
        return (ok = true, status = "DRY_RUN", updated_cells = 0, message = "Validated $(length(updates)) safe tab range(s); no API write performed.")
    end
    if isempty(strip(sa_json)) || isempty(strip(sheet_id))
        missing = String[]
        isempty(strip(sa_json)) && push!(missing, "GCP_SERVICE_ACCOUNT")
        isempty(strip(sheet_id)) && push!(missing, "TRACKER_SHEET_ID")
        return (ok = true, status = "SKIPPED", updated_cells = 0, message = "Missing env: $(join(missing, ", "))")
    end
    token = fetch_sheets_access_token(sa_json)
    resp = sheets_batch_update_values(token, strip(sheet_id), updates; value_input_option = value_input_option)
    n_cells = Int(get(resp, "totalUpdatedCells", 0))
    return (ok = true, status = "SYNCED", updated_cells = n_cells, message = "Updated $(n_cells) cell(s) across $(length(updates)) range(s).")
end

"""
    format_live_alerts_tsv(window, today_d, queue_rows, closing_cues) -> String

Format compact TSV rows (`kind\\tday\\tsymbol\\tverdict\\tmessage`) for the
lightweight `ntfy.sh` delta-only push step in `live.yml`:
- `09:45_ENTRY`: emits `GO` rows from `queue_rows`.
- `15:05_EXIT`: emits actionable `ClosingWindowCue` rows (skips `HOLD` cues).
"""
function format_live_alerts_tsv(
    window::AbstractString,
    today_d::Date,
    queue_rows::AbstractVector{QueueRow},
    closing_cues::AbstractVector{ClosingWindowCue} = ClosingWindowCue[],
)::String
    io = IOBuffer()
    day_str = Dates.format(today_d, dateformat"yyyy-mm-dd")
    fmt_px(x) = isnothing(x) ? "—" : @sprintf("₹%.2f", x)
    fmt_x(x) = isnothing(x) ? "—" : @sprintf("%.2fx", x)
    fmt_p(x) = isnothing(x) ? "—" : @sprintf("%.0f%%", x * 100.0)
    if window == "09:45_ENTRY"
        for r in queue_rows
            startswith(r.verdict, "GO") || continue
            msg = "$(r.symbol) $(r.verdict) | Qty $(something(r.qty, 0)) | ORH $(fmt_px(r.trigger)) | Max $(fmt_px(r.max_entry)) | S1/S2/S3 $(fmt_px(r.s1))/$(fmt_px(r.s2))/$(fmt_px(r.lod)) | T1+2R $(fmt_px(r.t1)) | PVol $(fmt_x(r.pvol)) | LoD $(fmt_p(r.lod_pct_atr)) — Confirm live on Zerodha Kite (delayed Yahoo)"
            println(io, "GO\t$(day_str)\t$(r.symbol)\t$(r.verdict)\t$(msg)")
        end
    elseif window == "15:05_EXIT"
        for c in closing_cues
            startswith(c.action, "15:05 HOLD") && continue
            sym = _strip_exchange_suffix(c.symbol)
            msg = "$(sym) (D$(c.days_held)) $(c.action) | LTP $(fmt_px(c.ltp)) | 10-DMA $(fmt_px(c.sma10)) | 20-DMA $(fmt_px(c.sma20)) | $(c.reason)"
            println(io, "EXIT\t$(day_str)\t$(sym)\t$(c.action)\t$(msg)")
        end
    end
    return String(take!(io))
end
