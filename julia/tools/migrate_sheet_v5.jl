#!/usr/bin/env julia
"""
Opt-in Google Sheet v5 Migration Tool (Pure Julia 1.13+).
Defaults strictly to `--dry-run` (prints the exact 10-tab lean migration plan &
consolidation offsets without touching any live Google Sheet).

Usage:
  julia --project=julia julia/tools/migrate_sheet_v5.jl [--dry-run]
  julia --project=julia julia/tools/migrate_sheet_v5.jl --apply   # requires GCP_SERVICE_ACCOUNT + TRACKER_SHEET_ID

Zero-#REF! consolidation strategy:
  1. Rename via `updateSheetProperties` (Google Sheets auto-rewrites all cross-tab formulas):
       `Dashboard & Sizing`   -> `Settings`       (hidden)
       `System CI & Releases` -> `System_CI`      (hidden)
       `Rules & Screens`      -> `Rules & Guide`  (visible)
       `Watchlist_Buckets`    -> `Watchlist_Feed` (hidden)
  2. Server-side `copyPaste` + exact formula rewrites before deleting retired tabs:
       `Live Auto-Scanner!A1:N40` -> `Watchlist_Feed!J1:W40`  (+9 cols)
       `Config_Export!A1:F49`     -> `Settings!A75:F123`      (+74 rows)
       `Jeff Sun Guide!A1:G468`   -> `Rules & Guide!L1:R468`  (+11 cols)
  3. Reference-checked deletion of dead/retired tabs:
       `945 AM Execution`, `EOD_Cache`, `CSV Data`,
       `Live Auto-Scanner`, `Config_Export`, `Jeff Sun Guide`
  4. Reorder into exact 6 visible + 4 hidden v5 tab layout & apply uniform formatting.

Safety guarantees:
  - Never modifies, deletes, or unmerges user rows in `Trade Journal`.
  - Never overwrites manual rows in `Focus & Watchlist` (only repoints `'Live Auto-Scanner'!` -> `'Watchlist_Feed'!`).
  - Refuses to delete any tab that still has an incoming formula reference.
"""

using HTTP
using JeffSunNSE
using JSON

const SCHEMA_PATH = joinpath(REPO_ROOT, "config", "sheet_schema.json")
const SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"

const RENAME_MAP = [
    "Dashboard & Sizing" => "Settings",
    "System CI & Releases" => "System_CI",
    "Rules & Screens" => "Rules & Guide",
    "Watchlist_Buckets" => "Watchlist_Feed",
]

function _col_to_num(col::AbstractString)::Int
    n = 0
    for ch in uppercase(col)
        n = n * 26 + (Int(ch) - 64)
    end
    return n
end

function _num_to_col(n::Int)::String
    buf = Char[]
    v = n
    while v > 0
        rem = (v - 1) % 26
        pushfirst!(buf, Char(65 + rem))
        v = (v - 1) ÷ 26
    end
    return String(buf)
end

"""
    rewrite_sheet_formula(formula, old_tab, new_tab; col_shift = 0, row_shift = 0) -> String

Rewrite cross-sheet references from `old_tab` to `new_tab`, shifting A1 column letters
by `col_shift` and row indices by `row_shift` (preserving `\$` anchors).
"""
function rewrite_sheet_formula(
    formula::AbstractString,
    old_tab::AbstractString,
    new_tab::AbstractString;
    col_shift::Int = 0,
    row_shift::Int = 0,
)::String
    isempty(formula) && return String(formula)
    (occursin(old_tab, formula)) || return String(formula)
    quoted_new = occursin(r"[^A-Za-z0-9_]", new_tab) ? "'$(new_tab)'" : new_tab
    esc_old = replace(old_tab, r"([.+*?^$()\[\]{}|\\])" => s"\\\1")
    # Match either 'Old Tab'! or OldTab! followed by an A1 cell or A1:B2 range
    pat = Regex("(?:'$(esc_old)'|$(esc_old))!(\\\$?[A-Z]+\\\$?\\d+(?::\\\$?[A-Z]+\\\$?\\d+)?)")
    shift_ref(ref_str) = begin
        parts = split(ref_str, ':')
        shifted = String[]
        for p in parts
            m = match(r"^(\$?)([A-Z]+)(\$?)(\d+)$", p)
            if m === nothing
                push!(shifted, String(p))
            else
                c_abs, c_let, r_abs, r_num = m.captures
                new_c = _num_to_col(_col_to_num(c_let) + col_shift)
                new_r = string(parse(Int, r_num) + row_shift)
                push!(shifted, "$(c_abs)$(new_c)$(r_abs)$(new_r)")
            end
        end
        return join(shifted, ":")
    end
    return replace(formula, pat => m -> begin
        rm = match(pat, m)
        "$(quoted_new)!$(shift_ref(rm.captures[1]))"
    end)
end

function build_v5_migration_plan(schema_path::AbstractString = SCHEMA_PATH)
    raw = JSON.parsefile(schema_path)
    v5 = raw["schemas"]["v5"]
    visible = String[String(x) for x in v5["visible_tabs"]]
    hidden = String[String(x) for x in v5["hidden_tabs"]]
    retired = String[String(x) for x in get(v5, "retired_tabs", String[])]
    offsets = get(v5, "consolidation_offsets", Dict{String, Any}())
    all_tabs = vcat(visible, hidden)
    ci_rows = Vector{Any}[Any["ID", "Assertion", "Range", "Rule", "Status"]]
    for a in v5["system_ci_assertions"]
        push!(ci_rows, Any[String(a["id"]), String(a["name"]), String(a["range"]), String(a["rule"]), "PENDING"])
    end
    return (
        version = String(v5["version"]),
        visible_tabs = visible,
        hidden_tabs = hidden,
        retired_tabs = retired,
        all_tabs = all_tabs,
        protected_tabs = String[String(x) for x in v5["protected_tabs"]],
        offsets = offsets,
        ranges = v5["ranges"],
        ci_rows = ci_rows,
    )
end

function print_v5_plan(plan)
    println("=== Jeff Sun NSE Sheet v5 Migration Plan ($(plan.version)) ===")
    println("  Total tabs:     $(length(plan.all_tabs)) (6 visible + 4 hidden)")
    println("  Visible (6):    $(join(plan.visible_tabs, ", "))")
    println("  Hidden (4):     $(join(plan.hidden_tabs, ", "))")
    println("  Retired (6):    $(join(plan.retired_tabs, ", "))")
    println("  Protected:      $(join(plan.protected_tabs, ", ")) (never modified, cleared, or unmerged)")
    println("  Renames (4):    Dashboard & Sizing->Settings | System CI & Releases->System_CI | Rules & Screens->Rules & Guide | Watchlist_Buckets->Watchlist_Feed")
    println("  Consolidation:  Live Auto-Scanner->Watchlist_Feed!J1:W40 (+9c) | Config_Export->Settings!A75:F123 (+74r) | Jeff Sun Guide->Rules & Guide!L1:R468 (+11c)")
    println("  Unified Queue:  $(plan.ranges["today_queue"]) (single queue — no duplicate tab)")
    println("  Top 5 Themes:   $(plan.ranges["today_themes_header"]) + $(plan.ranges["today_themes"])")
    println("  Section C:      $(plan.ranges["section_c"]) (atomic 26-row block with Col B Cat/Industry)")
    println("  System_CI:      $(length(plan.ci_rows) - 1) v5 contract assertions (existing 57/57 preserved)")
    for r in plan.ci_rows[2:end]
        println("    - $(r[1]) $(r[2]) [$(r[3])]")
    end
end

function _get_sheet_meta(token::AbstractString, sid::AbstractString)
    url = "$(SHEETS_API)/$(sid)?fields=sheets(properties(sheetId,title,index,hidden,gridProperties))"
    resp = HTTP.get(url, ["Authorization" => "Bearer $(token)"]; request_timeout = 30, status_exception = true)
    data = JSON.parse(String(resp.body))
    meta = Dict{String, Dict{String, Any}}()
    for sh in get(data, "sheets", Any[])
        p = sh["properties"]
        meta[String(p["title"])] = Dict{String, Any}(String(k) => v for (k, v) in p)
    end
    return meta
end

function _read_formulas(token::AbstractString, sid::AbstractString, range_str::AbstractString)::Vector{Vector{Any}}
    enc = HTTP.escapeuri(range_str)
    url = "$(SHEETS_API)/$(sid)/values/$(enc)?valueRenderOption=FORMULA"
    resp = HTTP.get(url, ["Authorization" => "Bearer $(token)"]; request_timeout = 30, status_exception = false)
    resp.status >= 300 && return Vector{Any}[]
    data = JSON.parse(String(resp.body))
    return [Vector{Any}(r) for r in get(data, "values", Any[])]
end

function _rewrite_formulas_on_tab!(
    token::AbstractString,
    sid::AbstractString,
    tab::AbstractString,
    read_range::AbstractString,
    rules::Vector{NamedTuple{(:old_tab, :new_tab, :col_shift, :row_shift), Tuple{String, String, Int, Int}}},
)::Int
    tab == "Trade Journal" && return 0 # hard protection
    rows = _read_formulas(token, sid, "'$(tab)'!$(read_range)")
    isempty(rows) && return 0
    updates = Pair{String, Vector{Vector{Any}}}[]
    for (r_idx, row) in enumerate(rows)
        for (c_idx, cell) in enumerate(row)
            if cell isa AbstractString && startswith(cell, "=")
                new_f = String(cell)
                for rl in rules
                    new_f = rewrite_sheet_formula(new_f, rl.old_tab, rl.new_tab; col_shift = rl.col_shift, row_shift = rl.row_shift)
                end
                if new_f != cell
                    col_let = _num_to_col(c_idx)
                    push!(updates, "'$(tab)'!$(col_let)$(r_idx):$(col_let)$(r_idx)" => Vector{Any}[Any[new_f]])
                end
            end
        end
    end
    isempty(updates) && return 0
    # Chunk into batches of 100 updates for reliability
    for i in 1:100:length(updates)
        chunk = updates[i:min(i + 99, length(updates))]
        sheets_batch_update_values(token, sid, chunk; value_input_option = "USER_ENTERED")
    end
    println("  Rewrote $(length(updates)) formula(s) on '$(tab)'")
    return length(updates)
end

function _rgb(hex::AbstractString)
    h = lstrip(hex, '#')
    return Dict(
        "red" => parse(Int, h[1:2]; base = 16) / 255.0,
        "green" => parse(Int, h[3:4]; base = 16) / 255.0,
        "blue" => parse(Int, h[5:6]; base = 16) / 255.0,
    )
end

function _copy_paste_req(src_id::Int, src_r::UnitRange{Int}, src_c::UnitRange{Int}, dst_id::Int, dst_r0::Int, dst_c0::Int)
    return Dict(
        "copyPaste" => Dict(
            "source" => Dict(
                "sheetId" => src_id,
                "startRowIndex" => first(src_r) - 1, "endRowIndex" => last(src_r),
                "startColumnIndex" => first(src_c) - 1, "endColumnIndex" => last(src_c),
            ),
            "destination" => Dict(
                "sheetId" => dst_id,
                "startRowIndex" => dst_r0 - 1, "endRowIndex" => dst_r0 - 1 + length(src_r),
                "startColumnIndex" => dst_c0 - 1, "endColumnIndex" => dst_c0 - 1 + length(src_c),
            ),
            "pasteType" => "PASTE_NORMAL",
        ),
    )
end

function _ensure_grid_req(sheet_id::Int, min_rows::Int, min_cols::Int, cur_gp::AbstractDict)
    r = max(min_rows, Int(get(cur_gp, "rowCount", min_rows)))
    c = max(min_cols, Int(get(cur_gp, "columnCount", min_cols)))
    return Dict(
        "updateSheetProperties" => Dict(
            "properties" => Dict(
                "sheetId" => sheet_id,
                "gridProperties" => Dict("rowCount" => r, "columnCount" => c),
            ),
            "fields" => "gridProperties(rowCount,columnCount)",
        ),
    )
end

function apply_v5_migration!(
    plan;
    sa_json::AbstractString = get(ENV, "GCP_SERVICE_ACCOUNT", ""),
    sheet_id::AbstractString = get(ENV, "TRACKER_SHEET_ID", ""),
)
    (isempty(strip(sa_json)) || isempty(strip(sheet_id))) &&
        throw(ArgumentError("Both GCP_SERVICE_ACCOUNT and TRACKER_SHEET_ID must be set for --apply"))
    token = fetch_sheets_access_token(sa_json)
    sid = strip(sheet_id)

    # 1. Idempotent renames (Sheets auto-rewrites all incoming cross-tab formulas!)
    meta = _get_sheet_meta(token, sid)
    rename_reqs = Any[]
    for (old_name, new_name) in RENAME_MAP
        if haskey(meta, old_name) && !haskey(meta, new_name)
            push!(rename_reqs, Dict(
                "updateSheetProperties" => Dict(
                    "properties" => Dict("sheetId" => meta[old_name]["sheetId"], "title" => new_name),
                    "fields" => "title",
                ),
            ))
            println("  Renaming tab: '$(old_name)' -> '$(new_name)'")
        end
    end
    if !isempty(rename_reqs)
        sheets_apply_batch_requests(token, sid, rename_reqs)
        meta = _get_sheet_meta(token, sid)
    end

    # Ensure all 10 v5 tabs exist with ample grid bounds before server-side copyPaste
    grid_reqs = Any[]
    target_grids = Dict(
        "TODAY" => (60, 16),
        "Focus & Watchlist" => (50, 16),
        "Scan Candidates" => (105, 30),
        "Market Diary" => (205, 16),
        "Rules & Guide" => (480, 20),
        "Settings" => (135, 15),
        "Watchlist_Feed" => (110, 25),
        "Compute_Status" => (40, 10),
        "System_CI" => (80, 10),
    )
    for tab in plan.all_tabs
        tab in plan.protected_tabs && continue
        if !haskey(meta, tab)
            mr, mc = get(target_grids, tab, (120, 24))
            ensure_sheet_tab!(token, sid, tab; rows = mr, cols = mc)
            println("  Created tab: '$(tab)'")
            meta = _get_sheet_meta(token, sid)
        end
        if haskey(target_grids, tab)
            mr, mc = target_grids[tab]
            push!(grid_reqs, _ensure_grid_req(Int(meta[tab]["sheetId"]), mr, mc, meta[tab]["gridProperties"]))
        end
    end
    !isempty(grid_reqs) && sheets_apply_batch_requests(token, sid, grid_reqs)
    meta = _get_sheet_meta(token, sid)

    # 2. Server-side copyPaste for consolidated tabs + exact formula rewrites (zero #REF!)
    col_shift_live = Int(get(plan.offsets, "live_scanner_to_watchlist_feed_col_shift", 9))
    row_shift_cfg = Int(get(plan.offsets, "config_export_to_settings_row_shift", 74))
    col_shift_guide = Int(get(plan.offsets, "jeff_guide_to_rules_guide_col_shift", 11))

    cp_reqs = Any[]
    rewrite_rules = NamedTuple{(:old_tab, :new_tab, :col_shift, :row_shift), Tuple{String, String, Int, Int}}[]

    if haskey(meta, "Live Auto-Scanner") && haskey(meta, "Watchlist_Feed")
        println("  Copying 'Live Auto-Scanner'!A1:N40 -> 'Watchlist_Feed'!J1:W40")
        push!(cp_reqs, _copy_paste_req(Int(meta["Live Auto-Scanner"]["sheetId"]), 1:40, 1:14, Int(meta["Watchlist_Feed"]["sheetId"]), 1, 1 + col_shift_live))
        push!(rewrite_rules, (old_tab = "Live Auto-Scanner", new_tab = "Watchlist_Feed", col_shift = col_shift_live, row_shift = 0))
    end
    if haskey(meta, "Config_Export") && haskey(meta, "Settings")
        println("  Copying 'Config_Export'!A1:F49 -> 'Settings'!A75:F123")
        push!(cp_reqs, _copy_paste_req(Int(meta["Config_Export"]["sheetId"]), 1:49, 1:6, Int(meta["Settings"]["sheetId"]), 1 + row_shift_cfg, 1))
        push!(rewrite_rules, (old_tab = "Config_Export", new_tab = "Settings", col_shift = 0, row_shift = row_shift_cfg))
    end
    if haskey(meta, "Jeff Sun Guide") && haskey(meta, "Rules & Guide")
        println("  Copying 'Jeff Sun Guide'!A1:G468 -> 'Rules & Guide'!L1:R468")
        push!(cp_reqs, _copy_paste_req(Int(meta["Jeff Sun Guide"]["sheetId"]), 1:468, 1:7, Int(meta["Rules & Guide"]["sheetId"]), 1, 1 + col_shift_guide))
        push!(rewrite_rules, (old_tab = "Jeff Sun Guide", new_tab = "Rules & Guide", col_shift = col_shift_guide, row_shift = 0))
    end
    !isempty(cp_reqs) && sheets_apply_batch_requests(token, sid, cp_reqs)

    if !isempty(rewrite_rules)
        for (tab, rng) in (
            ("Focus & Watchlist", "A1:O40"),
            ("Settings", "A1:L130"),
            ("System_CI", "A1:G70"),
            ("TODAY", "A1:O55"),
            ("Scan Candidates", "A1:AC100"),
            ("Market Diary", "A1:K50"),
        )
            haskey(meta, tab) && _rewrite_formulas_on_tab!(token, sid, tab, rng, rewrite_rules)
        end
    end

    # Idempotently un-shift any copyPaste-shifted Focus & Watchlist refs (77..81 -> 3..7) in Settings!A111:C115 (T36)
    if haskey(meta, "Settings")
        s_rows = _read_formulas(token, sid, "'Settings'!A111:C115")
        fix_updates = Pair{String, Vector{Vector{Any}}}[]
        for (ri, row) in enumerate(s_rows)
            for (ci, cell) in enumerate(row)
                if cell isa AbstractString && startswith(cell, "=") && occursin("'Focus & Watchlist'!", cell)
                    fixed = replace(cell, r"'Focus & Watchlist'!([A-Z]+)(\d+)" => m -> begin
                        mm = match(r"'Focus & Watchlist'!([A-Z]+)(\d+)", m)
                        rnum = parse(Int, mm.captures[2])
                        rnum >= 77 ? "'Focus & Watchlist'!$(mm.captures[1])$(rnum - row_shift_cfg)" : m
                    end)
                    if fixed != cell
                        col_let = _num_to_col(ci)
                        row_abs = 110 + ri
                        push!(fix_updates, "'Settings'!$(col_let)$(row_abs):$(col_let)$(row_abs)" => Vector{Any}[Any[fixed]])
                    end
                end
            end
        end
        if !isempty(fix_updates)
            sheets_batch_update_values(token, sid, fix_updates; value_input_option = "USER_ENTERED")
            println("  Restored $(length(fix_updates)) Focus & Watchlist formula ref(s) in 'Settings'!A111:C115")
        end
    end

    # 3. Verify zero incoming formula references before deleting any retired tab
    meta = _get_sheet_meta(token, sid)
    remaining_refs = Set{String}()
    for tab in plan.all_tabs
        haskey(meta, tab) || continue
        rng = tab == "Scan Candidates" ? "A1:AC100" : (tab == "Trade Journal" ? "A1:AA100" : (tab == "Rules & Guide" ? "A1:R470" : "A1:W130"))
        for row in _read_formulas(token, sid, "'$(tab)'!$(rng)")
            for cell in row
                if cell isa AbstractString && startswith(cell, "=")
                    for rt in plan.retired_tabs
                        occursin(rt, cell) && push!(remaining_refs, "$(tab)->$(rt)")
                    end
                end
            end
        end
    end

    del_reqs = Any[]
    for rt in plan.retired_tabs
        haskey(meta, rt) || continue
        rt in plan.protected_tabs && continue
        blocked = [x for x in remaining_refs if endswith(x, "->$(rt)")]
        if !isempty(blocked)
            println("  [SKIP DELETE] '$(rt)' still referenced by: $(join(sort!(blocked), ", "))")
        else
            push!(del_reqs, Dict("deleteSheet" => Dict("sheetId" => Int(meta[rt]["sheetId"]))))
            println("  Retiring dead/consolidated tab: '$(rt)'")
        end
    end
    !isempty(del_reqs) && sheets_apply_batch_requests(token, sid, del_reqs)

    # 4. Reorder exact 6 visible + 4 hidden v5 tab layout & apply uniform formatting
    meta = _get_sheet_meta(token, sid)
    tab_colors = Dict(
        "TODAY" => "#0f766e",
        "Focus & Watchlist" => "#0f766e",
        "Scan Candidates" => "#1d4ed8",
        "Market Diary" => "#1d4ed8",
        "Trade Journal" => "#15803d",
        "Rules & Guide" => "#4338ca",
        "Settings" => "#475569",
        "Watchlist_Feed" => "#475569",
        "Compute_Status" => "#475569",
        "System_CI" => "#475569",
    )
    frozen_rows = Dict(
        "TODAY" => 2,
        "Focus & Watchlist" => 2,
        "Scan Candidates" => 5,
        "Market Diary" => 2,
        "Rules & Guide" => 2,
        "Watchlist_Feed" => 1,
        "Compute_Status" => 1,
        "System_CI" => 1,
    )
    style_reqs = Any[]
    for (idx0, tab) in enumerate(plan.all_tabs)
        haskey(meta, tab) || continue
        sh_id = Int(meta[tab]["sheetId"])
        is_hidden = tab in plan.hidden_tabs
        props = Dict{String, Any}(
            "sheetId" => sh_id,
            "index" => idx0 - 1,
            "hidden" => is_hidden,
            "tabColorStyle" => Dict("rgbColor" => _rgb(get(tab_colors, tab, "#475569"))),
        )
        fields = "index,hidden,tabColorStyle"
        if tab != "Trade Journal" && haskey(frozen_rows, tab)
            props["gridProperties"] = Dict("frozenRowCount" => frozen_rows[tab])
            fields *= ",gridProperties.frozenRowCount"
        end
        push!(style_reqs, Dict("updateSheetProperties" => Dict("properties" => props, "fields" => fields)))
    end

    # Uniform header bar formatting on Watchlist_Feed / Compute_Status (never touches Trade Journal!)
    for (tab, cols_n) in (("Watchlist_Feed", 8), ("Compute_Status", 6))
        haskey(meta, tab) || continue
        sh_id = Int(meta[tab]["sheetId"])
        push!(style_reqs, Dict(
            "repeatCell" => Dict(
                "range" => Dict("sheetId" => sh_id, "startRowIndex" => 0, "endRowIndex" => 1, "startColumnIndex" => 0, "endColumnIndex" => cols_n),
                "cell" => Dict(
                    "userEnteredFormat" => Dict(
                        "backgroundColor" => _rgb("#0f172a"),
                        "textFormat" => Dict("bold" => true, "foregroundColor" => _rgb("#f8fafc"), "fontSize" => 10),
                        "horizontalAlignment" => "LEFT",
                    ),
                ),
                "fields" => "userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)",
            ),
        ))
    end
    # Ensure TOP 5 THEMES header on TODAY!A47:G47 + consistent header row style
    if haskey(meta, "TODAY")
        push!(style_reqs, Dict(
            "repeatCell" => Dict(
                "range" => Dict("sheetId" => Int(meta["TODAY"]["sheetId"]), "startRowIndex" => 46, "endRowIndex" => 47, "startColumnIndex" => 0, "endColumnIndex" => 7),
                "cell" => Dict(
                    "userEnteredFormat" => Dict(
                        "backgroundColor" => _rgb("#1e293b"),
                        "textFormat" => Dict("bold" => true, "foregroundColor" => _rgb("#f8fafc"), "fontSize" => 9),
                    ),
                ),
                "fields" => "userEnteredFormat(backgroundColor,textFormat)",
            ),
        ))
    end
    !isempty(style_reqs) && sheets_apply_batch_requests(token, sid, style_reqs)

    # 5. Live post-migration verification readout (check Column F status strictly!)
    final_meta = _get_sheet_meta(token, sid)
    ordered_tabs = sort!(collect(values(final_meta)); by = p -> Int(get(p, "index", 99)))
    println("\n=== Post-Migration Tabs ($(length(ordered_tabs))) ===")
    for p in ordered_tabs
        vis = Bool(get(p, "hidden", false)) ? "hidden " : "visible"
        println("  #$(Int(p["index"]) + 1) [$(vis)] $(p["title"])")
    end
    if haskey(final_meta, "System_CI")
        ci_vals = sheets_read_values(token, sid, "'System_CI'!A1:F65")
        pass_n = 0
        fail_rows = Vector{Any}[]
        for r in ci_vals
            isempty(r) && continue
            id = strip(string(r[1]))
            occursin(r"^T\d+", id) || continue
            status_cell = length(r) >= 6 ? uppercase(strip(string(r[6]))) : ""
            result_cell = length(r) >= 5 ? uppercase(strip(string(r[5]))) : ""
            if status_cell == "PASS" && !occursin("#REF!", result_cell)
                pass_n += 1
            elseif status_cell == "FAIL" || occursin("#REF!", result_cell)
                push!(fail_rows, r)
            end
        end
        println("\n=== Live System_CI: $(pass_n) PASS / $(length(fail_rows)) FAIL ===")
        for fr in fail_rows
            println("  FAIL: $(fr)")
        end
        !isempty(fail_rows) && error("Post-migration System_CI reported $(length(fail_rows)) failing check(s)!")
    end
end

function main(args::Vector{String})
    apply_mode = "--apply" in args
    plan = build_v5_migration_plan()
    print_v5_plan(plan)
    if apply_mode
        println("\nApplying zero-#REF! v5 migration to live target Sheet...")
        apply_v5_migration!(plan)
    else
        println("\n[DRY-RUN] No Google Sheet changes made. Pass --apply with credentials to execute.")
    end
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
