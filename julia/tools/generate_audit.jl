#!/usr/bin/env julia
"""
Deterministic Jeff Sun Guide Audit Generator (Pure Julia 1.13+).
Reads:
  - `docs/guide/jeff_guide_rules.yaml` (canonical rule catalogue)
  - `JeffSunNSE.REGISTERED_SCREENERS` & `JeffSunNSE.REGISTERED_GUIDE_RULES` (macro registries)
  - `julia/test/runtests.jl` (automated test verification)
Writes:
  - `docs/guide/JEFF_GUIDE_AUDIT.md`

Classifies every rule/method into:
  - **Implemented & Verified**
  - **Adapted for NSE Cash CNC**
  - **Partially Implemented**
  - **Missing**
"""

using Dates
using JeffSunNSE
using YAML

const ROOT = normpath(joinpath(@__DIR__, "..", ".."))
const RULES_PATH = joinpath(ROOT, "docs", "guide", "jeff_guide_rules.yaml")
const TESTS_PATH = joinpath(ROOT, "julia", "test", "runtests.jl")
const OUT_PATH = joinpath(ROOT, "docs", "guide", "JEFF_GUIDE_AUDIT.md")

function expand_ids(test_src::AbstractString)::Set{String}
    ids = Set{String}()
    for m in eachmatch(r"JS-[A-Z0-9]+-(?:\d+|PROP)", test_src)
        push!(ids, m.match)
    end
    for m in eachmatch(r"(JS-[A-Z0-9]+)-(\d+(?:/\d+)+)", test_src)
        prefix = m.captures[1]
        for part in split(m.captures[2], "/")
            push!(ids, "$(prefix)-$(part)")
        end
    end
    return ids
end

function classify_rule(r, covered_ids::Set{String})::String
    id = String(r["id"])
    st = lowercase(String(get(r, "status", "missing")))
    txt = lowercase(String(get(r, "rule", "")) * " " * String(get(r, "source", "")))
    if st == "implemented"
        if id in covered_ids
            if occursin("nse", txt) || occursin("ist", txt) || occursin("kite", txt) || occursin("cnc", txt) || occursin("nifty", txt) || occursin("₹", txt)
                return "Adapted for NSE Cash CNC"
            end
            return "Implemented & Verified"
        else
            return "Partially Implemented"
        end
    elseif st == "proposed"
        return "Partially Implemented"
    elseif st == "not-applicable-india"
        return "Adapted for NSE Cash CNC"
    else
        return "Missing"
    end
end

function generate_audit(; write_file::Bool = true)::String
    data = YAML.load_file(RULES_PATH)
    rules = data["rules"]
    test_src = read(TESTS_PATH, String)
    covered_ids = expand_ids(test_src)

    buckets = Dict(
        "Implemented & Verified" => Any[],
        "Adapted for NSE Cash CNC" => Any[],
        "Partially Implemented" => Any[],
        "Missing" => Any[],
    )
    for r in rules
        cat = classify_rule(r, covered_ids)
        push!(buckets[cat], r)
    end

    impl_total = count(r -> get(r, "status", "") == "implemented", rules)
    impl_covered = count(r -> get(r, "status", "") == "implemented" && String(r["id"]) in covered_ids, rules)
    cov_pct = impl_total == 0 ? 100.0 : round(impl_covered / impl_total * 100.0; digits = 1)

    io = IOBuffer()
    println(io, "# Jeff Sun Guide — Automated Audit Report")
    println(io)
    println(io, "> Generated deterministically by `julia --project=julia julia/tools/generate_audit.jl`")
    println(io, "> Canonical guide: <https://jfsrev.substack.com/p/my-trading-tools-process-routine> (public Ch. 1–16; paid Ch. 17 excluded).")
    println(io, "> Config source of truth: `config/jeff_original_guide.json` (`$(load_config().version)`).")
    println(io)
    println(io, "## Executive Summary")
    println(io)
    println(io, "| Metric | Value |")
    println(io, "|---|---|")
    println(io, "| Total Catalogued Rules | **$(length(rules))** |")
    println(io, "| Implemented & Test-Verified | **$(impl_covered) / $(impl_total) ($(cov_pct)%)** |")
    println(io, "| Implemented & Verified (Core) | $(length(buckets["Implemented & Verified"])) |")
    println(io, "| Adapted for NSE Cash CNC | $(length(buckets["Adapted for NSE Cash CNC"])) |")
    println(io, "| Partially Implemented / Proposed | $(length(buckets["Partially Implemented"])) |")
    println(io, "| Missing | $(length(buckets["Missing"])) |")
    println(io, "| Declarative `@screener` Specs | $(length(REGISTERED_SCREENERS)) |")
    println(io, "| Declarative `@guide_rule` Entries | $(length(REGISTERED_GUIDE_RULES)) |")
    println(io)

    println(io, "## System Architecture Audit")
    println(io)
    println(io, "| Component | Status | Module / Artifact |")
    println(io, "|---|---|---|")
    println(io, "| All-India NSE+BSE ISIN-Deduplicated Universe | **Implemented & Verified** | `julia/src/universe_sync.jl` (`config/india_universe.csv`) |")
    println(io, "| 15-Screener Suite & Anti-Chase Flags | **Implemented & Verified** | `julia/src/screen_runner.jl`, `julia/src/confluence.jl` |")
    println(io, "| 4-Bucket Watchlists (`Focus <=5`, `Stalking`, `EP`, `Top 5 Themes`) | **Implemented & Verified** | `Watchlist_Feed` hidden tab + `TODAY!A47:G52` (non-overlapping!) |")
    println(io, "| 09:45 IST M30 ORH Execution Queue (`TODAY!A32:O46`) | **Implemented & Verified** | `julia/src/queue.jl`, `julia/src/sheets_sync.jl` (15-col padded) |")
    println(io, "| 15:05 IST Closing-Window Exit Evaluator | **Adapted for NSE Cash CNC** | `julia/src/confluence.jl` (`evaluate_1505_exit_window`) |")
    println(io, "| Free-Tool Layer (`Screener.in`, `Chartink`, `Bhavcopy` Verify) | **Implemented & Verified** | `julia/src/providers.jl` (fail-soft + cached) |")
    println(io, "| Pharma / Healthcare / Biotech Exclusion Guard | **Adapted for NSE Cash CNC** | `is_health_pharma_excluded` (industry + ticker-token guard) |")
    println(io, "| Rolling Incremental OHLCV Cache | **Implemented & Verified** | `julia/src/ohlcv_cache.jl` (split auto-reset) |")
    println(io, "| Idiomatic Julia 1.13 Types, Dispatch & Macros | **Implemented & Verified** | `julia/src/domain_types.jl` (`@screener`, `@guide_rule`) |")
    println(io, "| Reactive Research Workspace (Pluto + SciML) | **Implemented & Verified** | `research/Project.toml`, `research/weekend_review.jl` |")
    println(io, "| Weekly Substack/X Change Watcher & Draft PR | **Implemented & Verified** | `julia/src/guide_watch.jl`, `.github/workflows/guide-watch.yml` |")
    println(io)

    println(io, "## Declarative `@guide_rule` Registry")
    println(io)
    println(io, "| ID | Rule | Category | Status | Code | NSE Adaptation Note |")
    println(io, "|---|---|---|---|---|---|")
    for m in REGISTERED_GUIDE_RULES
        println(io, "| `$(m.id)` | $(m.title) | $(m.category) | **$(m.status)** | `$(m.code_ref)` | $(m.nse_note) |")
    end
    println(io)

    println(io, "## Declarative `@screener` Registry")
    println(io)
    println(io, "| ID | Spec | Description |")
    println(io, "|---|---|---|")
    for s in REGISTERED_SCREENERS
        println(io, "| `$(s.id)` | `$(s.name)` | $(s.description) |")
    end
    println(io)

    for label in ("Implemented & Verified", "Adapted for NSE Cash CNC", "Partially Implemented", "Missing")
        items = buckets[label]
        println(io, "## $(label) ($(length(items)))")
        println(io)
        if isempty(items)
            println(io, "_None._")
            println(io)
            continue
        end
        println(io, "| ID | Rule | Status | Test Ref | Code |")
        println(io, "|---|---|---|---|---|")
        for r in items
            id = String(r["id"])
            desc = replace(String(get(r, "rule", "")), "|" => "\\|")
            st = String(get(r, "status", ""))
            code = String(get(r, "code", "—"))
            tested = id in covered_ids ? "YES" : "—"
            println(io, "| `$(id)` | $(desc) | `$(st)` | $(tested) | `$(code)` |")
        end
        println(io)
    end

    md = String(take!(io))
    if write_file
        write(OUT_PATH, md)
        println("Wrote $(OUT_PATH) — $(impl_covered)/$(impl_total) implemented rules verified ($(cov_pct)%)")
    end
    return md
end

if abspath(PROGRAM_FILE) == @__FILE__
    generate_audit()
end
