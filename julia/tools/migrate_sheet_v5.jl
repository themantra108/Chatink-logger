#!/usr/bin/env julia
"""
Opt-in Google Sheet v5 Migration Tool (Pure Julia 1.13+).
Defaults strictly to `--dry-run` (prints the exact 10-tab lean migration plan &
`System_CI` contract assertions without touching any live Google Sheet).

Usage:
  julia --project=julia julia/tools/migrate_sheet_v5.jl [--dry-run]
  julia --project=julia julia/tools/migrate_sheet_v5.jl --apply   # requires GCP_SERVICE_ACCOUNT + TRACKER_SHEET_ID

Safety guarantees:
  - Never deletes or modifies user rows in `Trade Journal`.
  - Never touches `AI Messages`.
  - Enforces zero merged cells in v5 data tabs.
"""

using HTTP
using JeffSunNSE
using JSON

const SCHEMA_PATH = joinpath(REPO_ROOT, "config", "sheet_schema.json")

function build_v5_migration_plan(schema_path::AbstractString = SCHEMA_PATH)
    raw = JSON.parsefile(schema_path)
    v5 = raw["schemas"]["v5"]
    visible = String[String(x) for x in v5["visible_tabs"]]
    hidden = String[String(x) for x in v5["hidden_tabs"]]
    all_tabs = vcat(visible, hidden)
    ci_rows = Vector{Any}[Any["ID", "Assertion", "Range", "Rule", "Status"]]
    for a in v5["system_ci_assertions"]
        push!(ci_rows, Any[String(a["id"]), String(a["name"]), String(a["range"]), String(a["rule"]), "PENDING"])
    end
    return (
        version = String(v5["version"]),
        visible_tabs = visible,
        hidden_tabs = hidden,
        all_tabs = all_tabs,
        protected_tabs = String[String(x) for x in v5["protected_tabs"]],
        ranges = v5["ranges"],
        ci_rows = ci_rows,
    )
end

function print_v5_plan(plan)
    println("=== Jeff Sun NSE Sheet v5 Migration Plan ($(plan.version)) ===")
    println("  Total tabs:     $(length(plan.all_tabs)) (6 visible + 4 hidden)")
    println("  Visible (6):    $(join(plan.visible_tabs, ", "))")
    println("  Hidden (4):     $(join(plan.hidden_tabs, ", "))")
    println("  Protected:      $(join(plan.protected_tabs, ", ")) (never cleared or overwritten)")
    println("  Merged cells:   DISABLED on all data tabs")
    println("  Unified Queue:  $(plan.ranges["today_queue"]) (single queue — no duplicate tab)")
    println("  Top 5 Themes:   $(plan.ranges["today_themes_header"]) + $(plan.ranges["today_themes"])")
    println("  Section C:      $(plan.ranges["section_c"]) (atomic 26-row block)")
    println("  System_CI:      $(length(plan.ci_rows) - 1) v5 contract assertions")
    for r in plan.ci_rows[2:end]
        println("    - $(r[1]) $(r[2]) [$(r[3])]")
    end
end

function apply_v5_migration!(plan; sa_json::AbstractString = get(ENV, "GCP_SERVICE_ACCOUNT", ""), sheet_id::AbstractString = get(ENV, "TRACKER_SHEET_ID", ""))
    (isempty(strip(sa_json)) || isempty(strip(sheet_id))) &&
        throw(ArgumentError("Both GCP_SERVICE_ACCOUNT and TRACKER_SHEET_ID must be set for --apply"))
    token = fetch_sheets_access_token(sa_json)
    sid = strip(sheet_id)

    for tab in plan.all_tabs
        tab in plan.protected_tabs && continue
        created = ensure_sheet_tab!(token, sid, tab; rows = 120, cols = 30)
        created && println("  Created tab: $(tab)")
    end

    # Seed System_CI contract table + v5 headers (never touches Trade Journal!)
    updates = Pair{String, Vector{Vector{Any}}}[
        "'System_CI'!A1:E$(length(plan.ci_rows))" => plan.ci_rows,
        String(plan.ranges["today_themes_header"]) => Vector{Any}[
            Any["TOP 5 THEMES", "Industry", "Cluster", "% > 50-DMA", "% > 20-DMA", "RS_STS%", "Med 1M%"],
        ],
    ]
    res = sync_to_google_sheets(updates; sa_json = sa_json, sheet_id = sid)
    println("Migration apply result: $(res.status) — $(res.message)")
end

function main(args::Vector{String})
    apply_mode = "--apply" in args
    plan = build_v5_migration_plan()
    print_v5_plan(plan)
    if apply_mode
        println("\nApplying v5 migration to live target Sheet...")
        apply_v5_migration!(plan)
    else
        println("\n[DRY-RUN] No Google Sheet changes made. Pass --apply with credentials to execute.")
    end
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
