#!/usr/bin/env julia
"""
Optional Local Dashboard Prototype (`GenieFramework.jl` / `Stipple.jl` + `StipplePlotly.jl`).
₹0/month local-only — Google Sheets remains the mobile cockpit.
Kept strictly isolated from `julia/Project.toml` so CI & live windows stay fast.

One-time local setup:
  julia --project=research/dashboard -e 'using Pkg; Pkg.add(["GenieFramework", "StipplePlotly", "Distributions"])'
Run:
  julia --project=research/dashboard research/dashboard_app.jl
"""

using Distributions
using GenieFramework
using Random
using Statistics
using StipplePlotly

@genietools

function _simulate_equity_curve(trades::Int, win_rate::Float64, avg_win_r::Float64, avg_loss_r::Float64, risk_pct::Float64; seed::Int = 42)
    rng = MersenneTwister(seed)
    eq = Vector{Float64}(undef, trades + 1)
    eq[1] = 100.0
    win_dist = truncated(Normal(avg_win_r, max(0.5, avg_win_r * 0.4)), 0.5, 12.0)
    peak = 100.0
    max_dd = 0.0
    for i in 1:trades
        r = rand(rng) < win_rate ? rand(rng, win_dist) : avg_loss_r
        eq[i + 1] = eq[i] * (1.0 + (risk_pct / 100.0) * r)
        peak = max(peak, eq[i + 1])
        max_dd = min(max_dd, (eq[i + 1] / peak - 1.0) * 100.0)
    end
    return eq, round(max_dd; digits = 2)
end

@app begin
    @in win_rate_pct = 35.0
    @in avg_win_r = 4.0
    @in stop_model = "-0.67R (3-Stop Ladder)"
    @in risk_pct = 0.35
    @in lod_cap_pct = 60.0
    @in trades_n = 250

    @out max_dd_pct = 0.0
    @out final_eq_idx = 100.0
    @out expectancy_r = 0.0
    @out atr_zone_traces = [
        PlotData(
            x = ["0–4x ATR (Buyable)", "4–6x ATR (1st Trim)", "6–8x ATR (Caution)", "8–10x ATR (Scale)", ">10x ATR (Core Trail)"],
            y = [45, 25, 15, 10, 5],
            plot = StipplePlotly.Charts.PLOT_TYPE_BAR,
            name = "50-MA ATR% Launchpad Zones (Ch. 2)",
        ),
    ]
    @out eq_traces = PlotData[]
    @out eq_layout = PlotLayout(title = PlotLayoutTitle(text = "3-Stop Equity Curve & Drawdown Sweep (Ch. 6 / Ch. 8–9)"))
    @out atr_layout = PlotLayout(title = PlotLayoutTitle(text = "ATR% from 50-MA Launchpad Distribution"))

    @onchange isready, win_rate_pct, avg_win_r, stop_model, risk_pct, lod_cap_pct, trades_n begin
        loss_r = startswith(stop_model, "-0.67") ? -0.67 : -1.0
        wr = win_rate_pct / 100.0
        expectancy_r = round(wr * avg_win_r + (1.0 - wr) * loss_r; digits = 3)
        eq_main, dd = _simulate_equity_curve(trades_n, wr, avg_win_r, loss_r, risk_pct; seed = 42)
        eq_hard, _ = _simulate_equity_curve(trades_n, wr, avg_win_r, -1.0, risk_pct; seed = 42)
        max_dd_pct = dd
        final_eq_idx = round(eq_main[end]; digits = 1)
        xs = collect(0:trades_n)
        eq_traces = [
            PlotData(x = xs, y = eq_main, name = "Active ($(loss_r)R stop)", plot = StipplePlotly.Charts.PLOT_TYPE_SCATTER),
            PlotData(x = xs, y = eq_hard, name = "Hard -1.0R baseline", plot = StipplePlotly.Charts.PLOT_TYPE_SCATTER),
        ]
    end
end

function ui()
    [
        h1("Jeff Sun NSE Local Cockpit (Ch. 2 / Ch. 8–9 Prototype)"),
        p("Local-only ₹0/month GenieFramework dashboard. Private Trade Journal & P&L are never loaded or committed."),
        row([
            cell(class = "st-module", [
                h5("Win Rate %"), slider(20:1:60, :win_rate_pct; label = true),
                h5("Avg Win R"), slider(2.0:0.5:8.0, :avg_win_r; label = true),
                h5("Stop Model"), select(:stop_model; options = ["-0.67R (3-Stop Ladder)", "-1.00R (Hard LoD)"]),
                h5("Risk / Trade %"), slider(0.25:0.05:1.0, :risk_pct; label = true),
                h5("LoD% Spring-Coil Cap"), slider(30:5:60, :lod_cap_pct; label = true),
            ]),
            cell(class = "st-module", [
                h4("Expectancy: {{expectancy_r}}R / trade | Final Eq: {{final_eq_idx}} | Max DD: {{max_dd_pct}}%"),
                plot(:eq_traces; layout = :eq_layout),
                plot(:atr_zone_traces; layout = :atr_layout),
            ]),
        ]),
    ]
end

@page("/", ui)

if abspath(PROGRAM_FILE) == @__FILE__
    up(8000; async = false)
end
