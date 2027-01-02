#!/usr/bin/env julia
"""
Optional Local AI Triage & Guide-Diff Prototype (`PromptingTools.jl` + `RAGTools.jl`).
100% local Ollama compatible (₹0 API cost) — zero impact on `julia/Project.toml` or CI.
Strict privacy: never pass Trade Journal, live P&L, Sheet/Drive IDs, or secrets.

One-time local setup:
  # Install Ollama locally (https://ollama.com) and pull a small model: `ollama pull llama3.2:3b`
  julia --project=research/ai -e 'using Pkg; Pkg.add(["PromptingTools", "YAML"])'
Run:
  julia --project=research/ai research/earnings_headline_triage.jl headline "Q3 results board meeting scheduled tomorrow"
  julia --project=research/ai research/earnings_headline_triage.jl diff-guide path/to/guide_watch_report.md
"""

using PromptingTools
using YAML

const REPO_ROOT = normpath(joinpath(@__DIR__, ".."))
const DEFAULT_MODEL = get(ENV, "OLLAMA_MODEL", "llama3.2:3b")

"""
Classify an NSE headline against Jeff Sun Rule #3 (Healthcare/Biotech) & Rule #6 (Earnings/Binary Events)
using local Ollama (`aigenerate` with `OllamaSchema`) — zero cloud API cost.
"""
function classify_headline(headline::AbstractString; model::AbstractString = DEFAULT_MODEL)::String
    sys = """
    You are a strict risk-triage classifier for a long-only NSE cash swing trading system.
    Classify the input headline into exactly ONE label:
    - BLOCK_BINARY: earnings/results announcement within 5 trading days, FDA/clinical binary event, merger/open offer, or trading halt
    - CAUTION_EVENT: macro rate decision, index rebalancing, F&O expiry volatility, or sector policy news
    - CLEAR: routine news with no immediate binary gap risk
    Reply with: <LABEL> | <one-line reason>.
    """
    msg = aigenerate(
        PromptingTools.OllamaSchema(),
        "$(sys)\n\nHeadline: $(headline)";
        model = model,
        verbose = false,
    )
    return strip(String(msg.content))
end

"""
Diff a Sunday `guide-watch.yml` Markdown report against `docs/guide/jeff_guide_rules.yaml`
to flag genuinely new public rules before opening a PR (ignores paywalled Ch. 17 / Rule #15).
"""
function diff_guide_watch(report_path::AbstractString; rules_path::AbstractString = joinpath(REPO_ROOT, "docs", "guide", "jeff_guide_rules.yaml"), model::AbstractString = DEFAULT_MODEL)::String
    isfile(report_path) || error("Report not found: $(report_path)")
    report = read(report_path, String)
    rules_yaml = YAML.load_file(rules_path)
    rule_ids = [string(r["id"], ": ", r["rule"]) for r in get(rules_yaml, "rules", Any[])]
    context = join(rule_ids, "\n")
    prompt = """
    Compare the weekly public Substack watch report below against the existing rule catalogue.
    List ONLY genuinely new or modified public rules (do NOT speculate about paywalled Ch. 17 or Rule #15).
    If nothing new affects rules, reply: NO_RULE_DELTA.

    Existing rules:
    $(first(context, 6000))

    Watch report:
    $(first(report, 4000))
    """
    msg = aigenerate(
        PromptingTools.OllamaSchema(),
        prompt;
        model = model,
        verbose = false,
    )
    return strip(String(msg.content))
end

if abspath(PROGRAM_FILE) == @__FILE__
    cmd = length(ARGS) >= 1 ? ARGS[1] : ""
    if cmd == "headline" && length(ARGS) >= 2
        println(classify_headline(join(ARGS[2:end], " ")))
    elseif cmd == "diff-guide" && length(ARGS) >= 2
        println(diff_guide_watch(ARGS[2]))
    else
        println("Usage:")
        println("  julia --project=research/ai research/earnings_headline_triage.jl headline \"<text>\"")
        println("  julia --project=research/ai research/earnings_headline_triage.jl diff-guide <report.md>")
    end
end
