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

    key_path, io = mktemp()
    try
        chmod(key_path, 0o600)
        write(io, private_key)
        close(io)
        sig_buf = IOBuffer()
        cmd = pipeline(`openssl dgst -sha256 -sign $(key_path) -binary`; stdin = IOBuffer(signing_input), stdout = sig_buf)
        run(cmd)
        return signing_input * "." * _b64url(take!(sig_buf))
    finally
        isopen(io) && close(io)
        isfile(key_path) && rm(key_path; force = true)
    end
end

"""Exchange a signed service-account JWT for a short-lived Google OAuth2 access token."""
function fetch_sheets_access_token(sa_json::AbstractString; timeout::Int = 20)::String
    sa = JSON.parse(sa_json)
    jwt = sign_rs256_jwt(sa)
    body = "grant_type=" * HTTP.escapeuri("urn:ietf:params:oauth:grant-type:jwt-bearer") *
           "&assertion=" * HTTP.escapeuri(jwt)
    resp = HTTP.post(
        SHEETS_TOKEN_URL,
        ["Content-Type" => "application/x-www-form-urlencoded"],
        body;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = true,
    )
    tok = JSON.parse(String(resp.body))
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
    resp = HTTP.get(
        url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = true,
    )
    data = JSON.parse(String(resp.body))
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
        error("Google Sheets batchUpdate HTTP $(resp.status): $(first(body_str, 500))")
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
        error("Google Sheets addSheet HTTP $(r2.status) for '$(tab_name)': $(first(String(r2.body), 400))")
    end
    return true
end

"""
    format_queue_row(r::QueueRow) -> Vector{Any}

Exact 15-column layout matching `TODAY!A31:O31`:
`Symbol | Verdict | Qty | S1 | S2 | S3 (LoD) | T1 +2R | Kite Order Text | PVol | LoD% | LTP | Max Entry | Trigger (M30 ORH) | GTT Limit Cap | Updated (IST)`
"""
function format_queue_row(r::QueueRow)::Vector{Any}
    rd(x, d = 2) = x === nothing ? "" : (isfinite(x) ? round(x; digits = d) : "")
    return Any[
        r.symbol,
        r.verdict,
        r.qty === nothing ? "" : r.qty,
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

"""
    build_watchlist_bucket_rows(conf; run_ist) -> Vector{Vector{Any}}

Rows for the dedicated non-overlapping `Watchlist_Buckets` tab (`Focus <=5`,
`EPISODIC PIVOT`, `STALKING`, and `TOP 5 THEME`). Never collides with `TODAY!A32:O46`
or user-owned `Focus & Watchlist!A1:O37`.
"""
function build_watchlist_bucket_rows(conf::ConfluenceReport; run_ist::AbstractString = format_ist(now_ist()))::Vector{Vector{Any}}
    rows = Vector{Any}[
        Any["Bucket", "Symbol / Theme", "Industry", "Hits", "ThemeRank", "Score / RS_STS", "Anti-Chase / Breadth", "Updated (IST)"],
    ]
    for (lbl, lst) in (
        ("FOCUS (<=5)", conf.focus),
        ("EPISODIC PIVOT", conf.episodic_pivots[1:min(15, end)]),
        ("STALKING", conf.stalking[1:min(40, end)]),
    )
        for c in lst
            push!(rows, Any[lbl, c.symbol, c.industry, c.screen_hit_count, c.theme_rs_rank, c.confluence_score, c.anti_chase.label, run_ist])
        end
    end
    for t in conf.top_themes
        push!(rows, Any["TOP 5 THEME", "#$(t.rank) $(t.industry)", "$(t.stocks) stk", "", t.rank, _cell(t.rs_sts_pct), @sprintf("%.0f%% >50D | %.0f%% >20D", t.pct_gt_50dma, t.pct_gt_20dma), run_ist])
    end
    return rows
end

"""
    build_evening_sheet_updates(res, conf, metrics, cfg; run_ist, rule_coverage_label, provider_statuses, include_bucket_tab)

Build atomic `values:batchUpdate` payload covering:
`Scan Candidates`, `Market Diary`, `EOD_Cache`, `CSV Data`, `Config_Export`,
`Compute_Status`, `Dashboard & Sizing`, `TODAY!A30:D30` & `TODAY!A48:G52` (Top 5 Themes only —
NEVER overwrites 9:45 Queue `TODAY!A32:O46`!), `Watchlist_Buckets` (non-overlapping),
and `Jeff Sun Guide!E1`. Never touches `Trade Journal`, `AI Messages`, or `Focus & Watchlist`.
"""
function build_evening_sheet_updates(
    res::EveningResult,
    conf::ConfluenceReport,
    metrics::AbstractVector{StockMetrics},
    cfg::TrackerConfig;
    run_ist::AbstractString = format_ist(now_ist()),
    rule_coverage_label::AbstractString = "50/50 (100%)",
    provider_statuses::Vector{ProviderStatus} = ProviderStatus[],
    include_bucket_tab::Bool = false,
)::Vector{Pair{String, Vector{Vector{Any}}}}
    updates = Pair{String, Vector{Vector{Any}}}[]

    # 1. Scan Candidates (Section A: confluence-ranked | Section B: Top themes | Section Z: screen flags)
    sc_meta = Vector{Any}[
        Any["Data As-Of", string(res.as_of), "Run Time (IST)", run_ist, "Universe Coverage", "$(res.valid_n)/$(res.universe_n)", "Active Regime", res.regime, "Engine", "JeffSunNSE.jl $(cfg.version)"],
    ]
    push!(updates, "'Scan Candidates'!A2:J2" => sc_meta)

    cand_rows = Vector{Any}[]
    for c in res.candidates
        push!(cand_rows, Any[
            c.rank, c.symbol, c.industry, round(c.close; digits = 2),
            round(c.adr20_pct / 100.0; digits = 4), round(c.atr14; digits = 2),
            @sprintf("%.2fx", c.ext_50ma_atr), round(c.avg_to_cr; digits = 1),
            c.rvol20 === nothing ? "" : @sprintf("%.2fx", c.rvol20),
            c.rs_1m_vs_nifty === nothing ? "" : round(c.rs_1m_vs_nifty / 100.0; digits = 4),
            c.ret_3m_pct === nothing ? "" : round(c.ret_3m_pct / 100.0; digits = 4),
            c.off_52w_high_pct === nothing ? "" : round(c.off_52w_high_pct / 100.0; digits = 4),
            c.ticket_note, "Julia EOD $(res.as_of)",
        ])
    end
    !isempty(cand_rows) && push!(updates, "'Scan Candidates'!A6:N$(5 + length(cand_rows))" => cand_rows)

    theme_rows = Vector{Any}[]
    for t in conf.all_themes[1:min(60, length(conf.all_themes))]
        push!(theme_rows, Any[
            t.rank, t.industry, t.stocks, t.pct_gt_50dma / 100.0, t.pct_gt_20dma / 100.0,
            _cell(t.med_1m_ret === nothing ? nothing : t.med_1m_ret / 100.0),
            _cell(t.med_3m_ret === nothing ? nothing : t.med_3m_ret / 100.0),
            _cell(t.rs_sts_pct), _cell(t.rs_thrust),
            t.rs_sts_pct === nothing ? "" : t.rank, # CI T48: Rank count == numeric RS_STS% count
        ])
    end
    while length(theme_rows) < 60
        push!(theme_rows, Any["" for _ in 1:10])
    end
    push!(updates, "'Scan Candidates'!P6:Y65" => theme_rows)

    flag_rows = [Any[c.screens.r84, c.screens.r90, c.screens.r95, c.screens.r85] for c in res.candidates]
    !isempty(flag_rows) && push!(updates, "'Scan Candidates'!Z6:AC$(5 + length(flag_rows))" => flag_rows)

    # 2. Config_Export (Single source of truth from config/jeff_original_guide.json)
    cfg_rows = build_config_export_rows(cfg; as_of_ist = run_ist)
    push!(updates, "'Config_Export'!A2:F$(1 + length(cfg_rows))" => cfg_rows)

    # 3. Compute_Status (includes provider telemetry summary)
    status_str = isempty(res.failed) ? "OK" : "PARTIAL"
    prov_summary = isempty(provider_statuses) ? "" :
                   " | " * join(["$(p.provider):$(p.status)" for p in provider_statuses], " ")
    push!(updates, "'Compute_Status'!A3:F3" => Vector{Any}[
        Any["evening", run_ist, status_str, "Coverage $(res.valid_n)/$(res.universe_n) | cand $(length(res.candidates)) | Focus $(length(conf.focus)) | Stalk $(length(conf.stalking)) | EP $(length(conf.episodic_pivots))$(prov_summary)", "EOD Yahoo + Bhavcopy/Screener.in/Chartink", cfg.version],
    ])

    # 4. EOD_Cache
    push!(updates, "'EOD_Cache'!A2:F2" => Vector{Any}[
        Any["Updated (IST)", run_ist, "Data As-Of", string(res.as_of), "Coverage", "$(res.valid_n)/$(res.universe_n)"],
    ])
    eod_rows = Vector{Any}[Any["Symbol", "Industry", "Date", "Close", "ADR20%", "ATR14", "Ext50MA", "AvgTO_Cr", "Stage2"]]
    for m in metrics[1:min(500, length(metrics))]
        push!(eod_rows, Any[
            m.symbol, m.industry, string(m.date), round(m.close; digits = 2),
            _cell(m.adr20_pct === nothing ? nothing : round(m.adr20_pct; digits = 2)),
            _cell(m.atr14 === nothing ? nothing : round(m.atr14; digits = 2)),
            _cell(m.ext_50ma_atr === nothing ? nothing : round(m.ext_50ma_atr; digits = 2)),
            _cell(m.avg_to_cr === nothing ? nothing : round(m.avg_to_cr; digits = 1)),
            m.stage2 ? "YES" : "NO",
        ])
    end
    push!(updates, "'EOD_Cache'!A4:I$(3 + length(eod_rows))" => eod_rows)

    # 5. CSV Data mirror
    push!(updates, "'CSV Data'!A3:D3" => Vector{Any}[Any["evening", run_ist, status_str, res.notes]])
    push!(updates, "'CSV Data'!Y3:AD3" => Vector{Any}[Any[string(res.as_of), _cell(res.nifty_close), res.regime, res.pct20, res.nh_52w, res.nl_52w]])

    # 6. Dashboard & Sizing snapshot strip
    push!(updates, "'Dashboard & Sizing'!I3:I5" => Vector{Any}[
        Any["$(cfg.version) | Rules $(rule_coverage_label)"],
        Any["$(res.regime) | $(cfg.session.orh_ready) IST ORH"],
        Any["$(round(Int, cfg.rules.lod_cap_atr * 100))% (Strict=$(round(Int, cfg.rules.lod_cap_atr_strict * 100))%)"],
    ])

    # 7. TODAY non-overlapping status + compact Top 5 Themes strip ONLY (A48:G52)!
    #    NEVER write to TODAY!A32:O46 here — that belongs exclusively to the 9:45 Queue!
    push!(updates, "'TODAY'!A30:D30" => Vector{Any}[
        Any["Status", "Evening EOD written $(run_ist)", "Last update (IST)", run_ist],
    ])
    theme_strip = Vector{Any}[]
    for i in 1:5
        if i <= length(conf.top_themes)
            t = conf.top_themes[i]
            push!(theme_strip, Any[
                "TOP #$(t.rank)", t.industry, "$(t.stocks) stk",
                @sprintf("%.0f%% >50D", t.pct_gt_50dma),
                @sprintf("%.0f%% >20D", t.pct_gt_20dma),
                _cell(t.rs_sts_pct),
                _cell(t.med_1m_ret === nothing ? nothing : round(t.med_1m_ret; digits = 1)),
            ])
        else
            push!(theme_strip, Any["", "", "", "", "", "", ""])
        end
    end
    push!(updates, "'TODAY'!A48:G52" => theme_strip)

    # Dedicated Watchlist_Buckets tab (opt-in after ensure_sheet_tab!)
    if include_bucket_tab
        b_rows = build_watchlist_bucket_rows(conf; run_ist = run_ist)
        # Pad trailing clear rows to avoid stale entries from previous days
        while length(b_rows) < 70
            push!(b_rows, Any["", "", "", "", "", "", "", ""])
        end
        push!(updates, "'Watchlist_Buckets'!A1:H$(length(b_rows))" => b_rows)
    end

    # 8. Jeff Sun Guide rule-coverage status inside existing A:G grid (Col E1 header — never touches A:D or F:G!)
    push!(updates, "'Jeff Sun Guide'!E1:E1" => Vector{Any}[
        Any["Covered in tracker? (Auto: $(rule_coverage_label) | Synced $(run_ist))"],
    ])

    return updates
end

"""
    build_live_sheet_updates(payload, cfg; window, closing_cues, queue_rows)

Build atomic `values:batchUpdate` payload for `live.yml` (`Live Auto-Scanner`, `Compute_Status`,
and `TODAY`). Always writes a full padded 15x15 block to `TODAY!A32:O46` (zero stale trailing cols).
Supports both **09:45 IST** entry checks and **15:05 IST** closing-window exit cues.
Never touches `Trade Journal` or `AI Messages`.
"""
function build_live_sheet_updates(
    payload::LivePayload,
    cfg::TrackerConfig;
    window::AbstractString = "INTRADAY",
    closing_cues::Vector{ClosingWindowCue} = ClosingWindowCue[],
    queue_rows::Vector{QueueRow} = QueueRow[],
)::Vector{Pair{String, Vector{Vector{Any}}}}
    updates = Pair{String, Vector{Vector{Any}}}[]
    n_focus = count(q -> q.tier == "FOCUS READY", payload.scanner)
    n_stalk = count(q -> q.tier == "STALK", payload.scanner)
    n_auto = count(q -> q.tier == "AUTO-PASS", payload.scanner)
    n_s2 = count(q -> q.stage2, payload.scanner)

    push!(updates, "'Live Auto-Scanner'!E1:L1" => Vector{Any}[
        Any["FOCUS READY:", n_focus, "STALK:", n_stalk, "AUTO-PASS:", n_auto, "STAGE 2: $(n_s2)", "TRACKED: $(length(payload.scanner))"],
    ])
    live_rows = Vector{Any}[]
    for q in payload.scanner[1:min(36, length(payload.scanner))]
        push!(live_rows, Any[
            q.symbol, q.category, q.tier, q.stage2 ? "YES" : "NO",
            _cell(q.ext_50 === nothing ? nothing : round(q.ext_50; digits = 3)),
            _cell(q.adr20_pct === nothing ? nothing : round(q.adr20_pct / 100.0; digits = 4)),
            _cell(q.ret_1m_pct === nothing ? nothing : round(q.ret_1m_pct / 100.0; digits = 4)),
            _cell(q.off_52w_pct === nothing ? nothing : round(q.off_52w_pct / 100.0; digits = 4)),
            _cell(q.ltp === nothing ? nothing : round(q.ltp; digits = 2)),
            _cell(q.avg_rupee_cr === nothing ? nothing : round(q.avg_rupee_cr; digits = 2)),
            _cell(q.sma50 === nothing ? nothing : round(q.sma50; digits = 2)),      # Col K: 50-DMA
            _cell(q.atr14 === nothing ? nothing : round(q.atr14; digits = 2)),      # Col L: ATR(14) (CI T24!)
            _cell(q.vars === nothing ? nothing : round(q.vars; digits = 2)),        # Col M: VARS
            _cell(q.vars === nothing ? nothing : round(q.vars; digits = 2)),        # Col N: VARS vs Nifty (Approx)
        ])
    end
    !isempty(live_rows) && push!(updates, "'Live Auto-Scanner'!A3:N$(2 + length(live_rows))" => live_rows)

    push!(updates, "'Compute_Status'!A5:F5" => Vector{Any}[
        Any["live", payload.run_ist, payload.status, "$(window) | $(length(payload.scanner)) syms | q=$(length(queue_rows)) | fail $(length(payload.failed)) | cues $(length(closing_cues))", payload.delay_label, cfg.version],
    ])
    push!(updates, "'TODAY'!A30:D30" => Vector{Any}[
        Any["Status", "Live [$(window)] $(payload.status) — $(payload.run_ist)", "Last update (IST)", payload.run_ist],
    ])
    if payload.nifty_ext !== nothing
        push!(updates, "'TODAY'!E4:E4" => Vector{Any}[Any[round(payload.nifty_ext; digits = 3)]])
    end

    # Clean 15-column 9:45 Queue written to TODAY!A32:O46 (padded to ALL 15 rows -> zero stale cells in H:O!)
    q_grid = Vector{Any}[]
    for r in queue_rows[1:min(15, length(queue_rows))]
        push!(q_grid, format_queue_row(r))
    end
    while length(q_grid) < 15
        push!(q_grid, Any["" for _ in 1:15])
    end
    push!(updates, "'TODAY'!A32:O46" => q_grid)

    if !isempty(closing_cues)
        cue_rows = Vector{Any}[Any["Symbol", "Days", "15:05 IST Exit Cue", "Reason", "LTP", "10-DMA", "20-DMA"]]
        for c in closing_cues
            push!(cue_rows, Any[
                c.symbol, c.days_held, c.action, c.reason,
                _cell(c.ltp === nothing ? nothing : round(c.ltp; digits = 2)),
                _cell(c.sma10 === nothing ? nothing : round(c.sma10; digits = 2)),
                _cell(c.sma20 === nothing ? nothing : round(c.sma20; digits = 2)),
            ])
        end
        push!(updates, "'TODAY'!A7:G$(6 + length(cue_rows))" => cue_rows)
    end
    return updates
end

"""
    append_market_diary_if_new(token, sheet_id, res) -> Bool

Append a new row to `Market Diary` only if `string(res.as_of)` is not already logged.
"""
function append_market_diary_if_new(token::AbstractString, sheet_id::AbstractString, res::EveningResult)::Bool
    existing = sheets_read_values(token, sheet_id, "'Market Diary'!A3:A100")
    target = string(res.as_of)
    for row in existing
        !isempty(row) && occursin(target, string(row[1])) && return false
    end
    next_row = 3 + length(existing)
    row_vals = Any[
        target, _cell(res.nifty_close), res.regime, round(res.pct20 / 100.0; digits = 4),
        res.nh_52w, res.nl_52w, res.nh_52w - res.nl_52w, _cell(res.ew_ratio),
        "Yahoo EOD concurrent (n=$(res.valid_n)/$(res.universe_n))", res.notes,
    ]
    sheets_batch_update_values(token, sheet_id, ["'Market Diary'!A$(next_row):J$(next_row)" => Vector{Any}[row_vals]])
    return true
end

"""
    sync_to_google_sheets(updates; sa_json, sheet_id, dry_run = false) -> NamedTuple

Safely execute a `values:batchUpdate` call using `GCP_SERVICE_ACCOUNT` + `TRACKER_SHEET_ID`.
Returns `(ok, status, updated_cells, message)` and never crashes CI when credentials are absent.
"""
function sync_to_google_sheets(
    updates::AbstractVector{<:Pair{String, <:AbstractVector}};
    sa_json::AbstractString = get(ENV, "GCP_SERVICE_ACCOUNT", ""),
    sheet_id::AbstractString = get(ENV, "TRACKER_SHEET_ID", ""),
    dry_run::Bool = false,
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
    resp = sheets_batch_update_values(token, strip(sheet_id), updates)
    n_cells = Int(get(resp, "totalUpdatedCells", 0))
    return (ok = true, status = "SYNCED", updated_cells = n_cells, message = "Updated $(n_cells) cell(s) across $(length(updates)) range(s).")
end
