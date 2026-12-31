### A Pluto.jl notebook ###
# v0.20.4

using Markdown
using InteractiveUtils

# ╔═╡ 10000001-0000-0000-0000-000000000001
begin
	using Pkg
	Pkg.activate(@__DIR__)
	using Dates, Distributions, Random, Statistics
end

# ╔═╡ 10000001-0000-0000-0000-000000000002
md"""
# Jeff Sun NSE — Weekend Review & SciML Stress Lab

Isolated reactive **Pluto.jl** notebook for weekend process review:
- Breadth & regime inspection from sanitized public CSVs (`data` branch or `julia/out/`)
- Screener confluence & Top 5 Themes exploration
- **Fat-tailed Monte Carlo drawdown stress-testing** via `Distributions.jl`
- Parameter sensitivity grid for stall-days, LoD cap, and win-rate/R-multiple expectancy

*Zero private secrets, Sheet IDs, or journal P&L live in this notebook.*
"""

# ╔═╡ 10000001-0000-0000-0000-000000000003
function read_simple_csv(path::AbstractString)
	isfile(path) || return Dict{String, Vector{String}}()
	lines = readlines(path)
	length(lines) < 2 && return Dict{String, Vector{String}}()
	headers = strip.(split(lines[1], ','))
	cols = Dict(h => String[] for h in headers)
	for ln in lines[2:end]
		isempty(strip(ln)) && continue
		vals = strip.(split(ln, ','))
		for (i, h) in enumerate(headers)
			push!(cols[h], i <= length(vals) ? vals[i] : "")
		end
	end
	return cols
end

# ╔═╡ 10000001-0000-0000-0000-000000000004
begin
	out_dir = normpath(joinpath(@__DIR__, "..", "julia", "out"))
	diary = read_simple_csv(joinpath(out_dir, "market_diary.csv"))
	themes = read_simple_csv(joinpath(out_dir, "themes_rs.csv"))
	buckets = read_simple_csv(joinpath(out_dir, "watchlist_buckets.csv"))
	(diary_rows = isempty(diary) ? 0 : length(first(values(diary))),
	 theme_rows = isempty(themes) ? 0 : length(first(values(themes))),
	 bucket_rows = isempty(buckets) ? 0 : length(first(values(buckets))))
end

# ╔═╡ 10000001-0000-0000-0000-000000000005
md"""
## Monte Carlo Drawdown Stress Test (`Distributions.jl`)

Models realistic swing-trading R-multiples:
- Wins follow a **shifted Gamma / fat-tailed distribution** (small steady wins + occasional 8R–15R outliers)
- Losses follow a clipped **Normal around `-avg_loss_r`** (accounts for slippage / gap risk beyond `-1.0R`)
"""

# ╔═╡ 10000001-0000-0000-0000-000000000006
function mc_stress_test(;
	sims::Int = 2000,
	trades::Int = 250,
	win_rate::Float64 = 0.35,
	avg_win_r::Float64 = 4.2,
	avg_loss_r::Float64 = 0.72,
	risk_pct::Float64 = 0.0035,
	seed::Int = 42,
)
	rng = MersenneTwister(seed)
	win_dist = Gamma(2.2, avg_win_r / 2.2)
	loss_dist = truncated(Normal(avg_loss_r, 0.25), 0.2, 2.2)
	bern = Bernoulli(win_rate)

	finals = Vector{Float64}(undef, sims)
	max_dds = Vector{Float64}(undef, sims)
	max_streaks = Vector{Int}(undef, sims)

	for s in 1:sims
		eq = 1.0
		peak = 1.0
		mdd = 0.0
		streak = 0
		mstreak = 0
		for _ in 1:trades
			if rand(rng, bern)
				r = rand(rng, win_dist)
				streak = 0
			else
				r = -rand(rng, loss_dist)
				streak += 1
				mstreak = max(mstreak, streak)
			end
			eq *= max(0.01, 1.0 + risk_pct * r)
			peak = max(peak, eq)
			mdd = max(mdd, (peak - eq) / peak)
		end
		finals[s] = (eq - 1.0) * 100.0
		max_dds[s] = mdd * 100.0
		max_streaks[s] = mstreak
	end

	return (
		p5_ret = round(quantile(finals, 0.05); digits = 1),
		med_ret = round(median(finals); digits = 1),
		p95_ret = round(quantile(finals, 0.95); digits = 1),
		med_dd = round(median(max_dds); digits = 1),
		p95_dd = round(quantile(max_dds, 0.95); digits = 1),
		med_streak = Int(round(median(max_streaks))),
	)
end

# ╔═╡ 10000001-0000-0000-0000-000000000007
stress_table = [
	merge((regime = lbl, risk_pct = rp), mc_stress_test(; risk_pct = rp))
	for (lbl, rp) in (("Defensive", 0.0025), ("Selective", 0.0035), ("Aggressive", 0.0050))
]

# ╔═╡ 10000001-0000-0000-0000-000000000008
md"""
## Parameter Sensitivity Sweep (Win Rate × Risk%)
Quick grid check before changing any `config/jeff_original_guide.json` threshold.
"""

# ╔═╡ 10000001-0000-0000-0000-000000000009
sensitivity_grid = [
	(win_rate = wr, risk_pct = rp, res = mc_stress_test(; sims = 600, win_rate = wr, risk_pct = rp))
	for wr in (0.30, 0.35, 0.40), rp in (0.0025, 0.0035, 0.0050)
]

# ╔═╡ Cell order:
# ╠═10000001-0000-0000-0000-000000000001
# ╟─10000001-0000-0000-0000-000000000002
# ╠═10000001-0000-0000-0000-000000000003
# ╠═10000001-0000-0000-0000-000000000004
# ╟─10000001-0000-0000-0000-000000000005
# ╠═10000001-0000-0000-0000-000000000006
# ╠═10000001-0000-0000-0000-000000000007
# ╟─10000001-0000-0000-0000-000000000008
# ╠═10000001-0000-0000-0000-000000000009
