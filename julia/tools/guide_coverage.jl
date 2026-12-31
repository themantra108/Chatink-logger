#!/usr/bin/env julia
"""
Verify that every `status: implemented` rule in `docs/guide/jeff_guide_rules.yaml`
is referenced by at least one test in `julia/test/runtests.jl`.
"""

using YAML

const ROOT = normpath(joinpath(@__DIR__, "..", ".."))
const RULES_PATH = joinpath(ROOT, "docs", "guide", "jeff_guide_rules.yaml")
const TESTS_PATH = joinpath(ROOT, "julia", "test", "runtests.jl")

function expand_ids(test_src::AbstractString)::Set{String}
    ids = Set{String}()
    for m in eachmatch(r"JS-[A-Z0-9]+-(?:\d+|PROP)", test_src)
        push!(ids, m.match)
    end
    # Expand shorthand comments like JS-LOD-01/02 or JS-EXIT-02/03/04/05
    for m in eachmatch(r"(JS-[A-Z0-9]+)-(\d+(?:/\d+)+)", test_src)
        prefix = m.captures[1]
        for part in split(m.captures[2], "/")
            push!(ids, "$(prefix)-$(part)")
        end
    end
    return ids
end

function main()
    data = YAML.load_file(RULES_PATH)
    rules = data["rules"]
    test_src = read(TESTS_PATH, String)
    covered_ids = expand_ids(test_src)

    implemented = [r["id"] for r in rules if get(r, "status", "") == "implemented"]
    proposed = [r["id"] for r in rules if get(r, "status", "") == "proposed"]
    na_india = [r["id"] for r in rules if get(r, "status", "") == "not-applicable-India"]

    uncovered = [id for id in implemented if !(id in covered_ids)]
    pct = isempty(implemented) ? 100.0 : (length(implemented) - length(uncovered)) / length(implemented) * 100.0

    println("Julia Jeff guide rule coverage: $(length(implemented) - length(uncovered)) of $(length(implemented)) implemented rules ($(round(pct; digits = 1))%)")
    println("Uncovered implemented rules: $(isempty(uncovered) ? "none" : join(uncovered, ", "))")
    println("Proposed rules: $(join(proposed, ", "))")
    println("Not applicable in India: $(join(na_india, ", "))")

    isempty(uncovered) || exit(1)
end

main()
