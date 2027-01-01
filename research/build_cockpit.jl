#!/usr/bin/env julia
"""
Jeff Sun NSE Visual Cockpit Generator (Pure Julia 1.13+ -> Self-Contained Dark-Mode HTML).

Mirrors Jeff Sun's actual visual routine layout (zero JS build step, zero server, zero copyrighted third-party images):
- Ch. 2 Chart Pane: Log-scale Candlestick + 6-MA stack (10/20/50/100/150/200 DMA),
                    Pocket Pivot dots, RVOL-first (50D) volume, VARS histogram,
                    ATR% multiple from 50-MA (4x / 6x / 8x / 10x zones).
- Ch. 5 Situational Awareness: Breadth (% > 20/50/200-DMA, 50% MMTW line),
                               Top 5 Themes RS_STS% (+ >5x ATR caution), Index Extension.
- Ch. 8-9 6 Graphics Panel: Expectancy Matrix, Losing-Streak Table, Capital/ADR% + DP Break-Even,
                            3-Stop (-0.67R) vs Hard (-1.0R) Equity Curve, R-Distribution,
                            Nifty 50 Index Mapping with regime bands.

Reads ONLY sanitized public CSVs (`eod_bars.csv.gz`, `themes_rs.csv`, `market_diary.csv`, `scan_candidates.csv`).
Never touches private `Trade Journal`, live P&L, Sheet IDs, or secrets.

Usage:
  julia --project=research research/build_cockpit.jl \
    --bars path/to/eod_bars.csv.gz \
    --themes path/to/themes_rs.csv \
    --diary path/to/market_diary.csv \
    --out research/out/jeff_sun_cockpit.html \
    --max-symbols 12
"""

using Dates
using JSON
using Printf
using Random
using Statistics

function _parse_arg(args::Vector{String}, flag::String, default::String)
    i = findfirst(==(flag), args)
    (i !== nothing && i < length(args)) ? args[i + 1] : default
end

function _split_csv_line(line::AbstractString)::Vector{String}
    out = String[]
    buf = IOBuffer()
    in_q = false
    for ch in line
        if ch == '"'
            in_q = !in_q
        elseif ch == ',' && !in_q
            push!(out, strip(String(take!(buf))))
        else
            write(buf, ch)
        end
    end
    push!(out, strip(String(take!(buf))))
    return out
end

function _read_csv(path::AbstractString)::Tuple{Vector{String}, Vector{Vector{String}}}
    (isempty(path) || !isfile(path)) && return String[], Vector{String}[]
    raw = endswith(path, ".gz") ? read(`gzip -dc $(path)`, String) : read(path, String)
    lines = split(raw, '\n')
    isempty(lines) && return String[], Vector{String}[]
    headers = _split_csv_line(rstrip(lines[1], '\r'))
    rows = Vector{String}[]
    for k in 2:length(lines)
        ln = rstrip(lines[k], '\r')
        isempty(strip(ln)) && continue
        push!(rows, _split_csv_line(ln))
    end
    return headers, rows
end

function _rolling_sma(xs::Vector{Float64}, w::Int)::Vector{Union{Float64, Nothing}}
    n = length(xs)
    out = Vector{Union{Float64, Nothing}}(nothing, n)
    w <= 0 && return out
    s = 0.0
    for i in 1:n
        s += xs[i]
        if i > w
            s -= xs[i - w]
        end
        if i >= w
            out[i] = round(s / w; digits = 2)
        end
    end
    return out
end

function _atr14(h::Vector{Float64}, l::Vector{Float64}, c::Vector{Float64})::Vector{Union{Float64, Nothing}}
    n = length(c)
    tr = Vector{Float64}(undef, n)
    tr[1] = h[1] - l[1]
    for i in 2:n
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    end
    return _rolling_sma(tr, 14)
end

function _build_series_payload(sym::String, dates::Vector{String}, o::Vector{Float64}, h::Vector{Float64}, l::Vector{Float64}, c::Vector{Float64}, v::Vector{Float64}, nifty_ret20::Dict{String, Float64})
    n = length(c)
    sma10 = _rolling_sma(c, 10)
    sma20 = _rolling_sma(c, 20)
    sma50 = _rolling_sma(c, 50)
    sma100 = _rolling_sma(c, 100)
    sma150 = _rolling_sma(c, 150)
    sma200 = _rolling_sma(c, 200)
    atr = _atr14(h, l, c)
    v50 = _rolling_sma(v, 50)
    rvol = Vector{Union{Float64, Nothing}}(nothing, n)
    ext50 = Vector{Union{Float64, Nothing}}(nothing, n)
    pp_x = String[]
    pp_y = Float64[]
    vars = Vector{Union{Float64, Nothing}}(nothing, n)
    for i in 1:n
        if v50[i] !== nothing && v50[i] > 0
            rvol[i] = round(v[i] / v50[i]; digits = 2)
        end
        if atr[i] !== nothing && atr[i] > 0 && sma50[i] !== nothing
            ext50[i] = round((c[i] - sma50[i]) / atr[i]; digits = 2)
        end
        if i >= 12 && c[i] > c[i - 1]
            max_dn = 0.0
            for j in (i - 10):(i - 1)
                if c[j] < c[j - 1]
                    max_dn = max(max_dn, v[j])
                end
            end
            if max_dn > 0 && v[i] > max_dn
                push!(pp_x, dates[i])
                push!(pp_y, rvol[i] === nothing ? 1.0 : rvol[i])
            end
        end
        if i >= 21 && atr[i] !== nothing && atr[i] > 0 && c[i - 20] > 0 && haskey(nifty_ret20, dates[i])
            s_ret = (c[i] / c[i - 20] - 1.0) * 100.0
            adr_pct = (atr[i] / c[i]) * 100.0
            vars[i] = adr_pct > 0 ? round((s_ret - nifty_ret20[dates[i]]) / adr_pct; digits = 2) : nothing
        end
    end
    keep = max(1, n - 180 + 1):n
    return Dict(
        "symbol" => sym,
        "dates" => dates[keep],
        "open" => round.(o[keep]; digits = 2),
        "high" => round.(h[keep]; digits = 2),
        "low" => round.(l[keep]; digits = 2),
        "close" => round.(c[keep]; digits = 2),
        "volume" => round.(v[keep]; digits = 0),
        "sma10" => sma10[keep],
        "sma20" => sma20[keep],
        "sma50" => sma50[keep],
        "sma100" => sma100[keep],
        "sma150" => sma150[keep],
        "sma200" => sma200[keep],
        "rvol" => rvol[keep],
        "ext50" => ext50[keep],
        "vars" => vars[keep],
        "pp_x" => filter(>=(dates[first(keep)]), pp_x),
        "pp_y" => [pp_y[k] for k in eachindex(pp_x) if pp_x[k] >= dates[first(keep)]],
    )
end

function _mc_equity(n_trades::Int, wr::Float64, avg_win::Float64, loss_r::Float64, risk_pct::Float64; seed::Int = 42)
    rng = MersenneTwister(seed)
    eq = Vector{Float64}(undef, n_trades + 1)
    eq[1] = 100.0
    rs = Float64[]
    for i in 1:n_trades
        r = rand(rng) < wr ? clamp(avg_win * (0.4 + 1.2 * rand(rng)^1.4), 0.5, 12.0) : loss_r
        push!(rs, round(r; digits = 2))
        eq[i + 1] = round(eq[i] * (1.0 + risk_pct * r); digits = 2)
    end
    return eq, rs
end

function build_cockpit_html(;
    bars_path::AbstractString,
    themes_path::AbstractString = "",
    diary_path::AbstractString = "",
    scans_path::AbstractString = "",
    out_path::AbstractString = "research/out/jeff_sun_cockpit.html",
    max_symbols::Int = 12,
)::String
    bh, brows = _read_csv(bars_path)
    idx_sym = findfirst(==("Symbol"), bh)
    idx_dt = findfirst(==("Date"), bh)
    idx_o = findfirst(==("Open"), bh)
    idx_h = findfirst(==("High"), bh)
    idx_l = findfirst(==("Low"), bh)
    idx_c = findfirst(==("Close"), bh)
    idx_v = findfirst(==("Volume"), bh)
    by_sym = Dict{String, Vector{Tuple{String, Float64, Float64, Float64, Float64, Float64}}}()
    if all(!isnothing, (idx_sym, idx_dt, idx_o, idx_h, idx_l, idx_c, idx_v))
        for r in brows
            length(r) < max(idx_sym, idx_dt, idx_o, idx_h, idx_l, idx_c, idx_v) && continue
            sym = replace(uppercase(r[idx_sym]), r"\.(NS|BO)$" => "")
            o = tryparse(Float64, r[idx_o]); h = tryparse(Float64, r[idx_h])
            l = tryparse(Float64, r[idx_l]); c = tryparse(Float64, r[idx_c])
            v = tryparse(Float64, r[idx_v])
            (o === nothing || h === nothing || l === nothing || c === nothing || v === nothing) && continue
            push!(get!(by_sym, sym, Tuple{String, Float64, Float64, Float64, Float64, Float64}[]), (r[idx_dt], o, h, l, c, v))
        end
    end
    for vec in values(by_sym)
        sort!(vec; by = first)
    end

    # Compute Nifty 20D return map for VARS histogram
    nifty_key = haskey(by_sym, "^NSEI") ? "^NSEI" : (haskey(by_sym, "NIFTYBEES") ? "NIFTYBEES" : "")
    nifty_ret20 = Dict{String, Float64}()
    if !isempty(nifty_key)
        nv = by_sym[nifty_key]
        for i in 21:length(nv)
            nv[i - 20][5] > 0 && (nifty_ret20[nv[i][1]] = (nv[i][5] / nv[i - 20][5] - 1.0) * 100.0)
        end
    end

    # Pick ordered symbols: Nifty first + top Scan Candidates + liquid fallbacks
    ordered = String[]
    !isempty(nifty_key) && push!(ordered, nifty_key)
    sh, srows = _read_csv(scans_path)
    if !isempty(sh) && !isempty(srows)
        si = findfirst(x -> lowercase(x) in ("symbol", "ticker"), sh)
        if si !== nothing
            for r in srows
                si <= length(r) || continue
                sym = replace(uppercase(r[si]), r"\.(NS|BO)$" => "")
                if haskey(by_sym, sym) && !(sym in ordered)
                    push!(ordered, sym)
                    length(ordered) >= max_symbols && break
                end
            end
        end
    end
    for sym in sort!(collect(keys(by_sym)))
        length(ordered) >= max_symbols && break
        sym in ordered || push!(ordered, sym)
    end

    series_map = Dict{String, Any}()
    for sym in ordered
        vec = by_sym[sym]
        length(vec) < 30 && continue
        ds = [x[1] for x in vec]; os = [x[2] for x in vec]; hs = [x[3] for x in vec]
        ls = [x[4] for x in vec]; cs = [x[5] for x in vec]; vs = [x[6] for x in vec]
        series_map[sym] = _build_series_payload(sym, ds, os, hs, ls, cs, vs, nifty_ret20)
    end

    # Themes RS payload
    th, trows = _read_csv(themes_path)
    themes_payload = Dict("names" => String[], "rs" => Float64[], "ext" => Float64[], "warn" => Bool[])
    if !isempty(th) && !isempty(trows)
        ni = findfirst(x -> occursin("industry", lowercase(x)) || occursin("theme", lowercase(x)), th)
        ri = findfirst(x -> occursin("rs", lowercase(x)), th)
        ei = findfirst(x -> occursin("ext", lowercase(x)), th)
        for r in trows
            ni === nothing && continue
            name = r[ni]
            low = lowercase(name)
            (occursin("pharma", low) || occursin("health", low) || occursin("biotech", low)) && continue
            rsv = (ri !== nothing && ri <= length(r)) ? something(tryparse(Float64, r[ri]), 0.0) : 0.0
            rsv = rsv <= 1.5 ? round(rsv * 100.0; digits = 1) : round(rsv; digits = 1)
            exv = (ei !== nothing && ei <= length(r)) ? something(tryparse(Float64, r[ei]), 0.0) : 0.0
            push!(themes_payload["names"], name)
            push!(themes_payload["rs"], rsv)
            push!(themes_payload["ext"], exv)
            push!(themes_payload["warn"], exv > 5.0)
            length(themes_payload["names"]) >= 10 && break
        end
    end

    # Breadth diary payload
    dh, drows = _read_csv(diary_path)
    diary_payload = Dict("dates" => String[], "b20" => Float64[], "b50" => Float64[], "b200" => Float64[])
    if !isempty(dh) && !isempty(drows)
        di = findfirst(x -> occursin("date", lowercase(x)) || lowercase(x) == "asof", dh)
        i20 = findfirst(x -> occursin("20", x), dh)
        i50 = findfirst(x -> occursin("50", x) && !occursin("nifty", lowercase(x)), dh)
        i200 = findfirst(x -> occursin("200", x), dh)
        for r in drows
            di === nothing && continue
            push!(diary_payload["dates"], r[di])
            push!(diary_payload["b20"], (i20 !== nothing && i20 <= length(r)) ? something(tryparse(Float64, r[i20]), 0.0) : 0.0)
            push!(diary_payload["b50"], (i50 !== nothing && i50 <= length(r)) ? something(tryparse(Float64, r[i50]), 0.0) : 0.0)
            push!(diary_payload["b200"], (i200 !== nothing && i200 <= length(r)) ? something(tryparse(Float64, r[i200]), 0.0) : 0.0)
        end
    end

    # Ch. 8-9 6 Graphics analytics (deterministic reference model: ₹55K @ 0.35%, -0.67R vs -1.0R)
    eq3, r_dist = _mc_equity(250, 0.30, 4.3, -0.67, 0.0035; seed = 42)
    eq1, _ = _mc_equity(250, 0.30, 4.3, -1.00, 0.0035; seed = 42)
    wrs = [0.25, 0.30, 0.35, 0.40, 0.45, 0.50]
    awins = [2.0, 3.0, 4.0, 5.0, 6.0]
    exp_z = [[round(wr * aw - (1.0 - wr) * 0.67; digits = 2) for aw in awins] for wr in wrs]

    payload = Dict(
        "symbols" => [s for s in ordered if haskey(series_map, s)],
        "series" => series_map,
        "niftyKey" => nifty_key,
        "themes" => themes_payload,
        "diary" => diary_payload,
        "mc" => Dict("x" => collect(0:250), "eq3" => eq3, "eq1" => eq1, "rDist" => r_dist),
        "expectancy" => Dict("wr" => ["$(Int(round(w*100)))%" for w in wrs], "aw" => ["+$(a)R" for a in awins], "z" => exp_z),
    )

    json_blob = JSON.json(payload)
    html = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Jeff Sun NSE Visual Cockpit (v5.0.1)</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --fg:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --good:#3fb950; --warn:#d29922; --bad:#f85149; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--fg); padding:16px; }
  header { display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:12px; margin-bottom:14px; border-bottom:1px solid var(--border); padding-bottom:12px; }
  h1 { margin:0; font-size:18px; letter-spacing:-0.01em; }
  .sub { color:var(--muted); font-size:12px; }
  select { background:var(--card); color:var(--fg); border:1px solid var(--border); border-radius:6px; padding:6px 10px; font-size:13px; }
  .grid2 { display:grid; grid-template-columns:repeat(auto-fit, minmax(360px, 1fr)); gap:12px; margin-top:12px; }
  .grid3 { display:grid; grid-template-columns:repeat(auto-fit, minmax(280px, 1fr)); gap:12px; margin-top:12px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px; }
  .card h2 { margin:0 0 8px 0; font-size:13px; color:var(--accent); text-transform:uppercase; letter-spacing:0.04em; }
  table { width:100%; border-collapse:collapse; font-size:12px; }
  th, td { border-bottom:1px solid var(--border); padding:6px 8px; text-align:right; }
  th:first-child, td:first-child { text-align:left; }
  th { color:var(--muted); font-weight:600; }
  .pill { display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; border:1px solid var(--border); color:var(--muted); margin-right:6px; }
  .warn { color:var(--warn); } .good { color:var(--good); } .bad { color:var(--bad); }
  a { color:var(--accent); text-decoration:none; }
</style>
</head>
<body>
<header>
  <div>
    <h1>Jeff Sun NSE Visual Cockpit <span class="pill">v5.0.1</span><span class="pill">Log Scale · 6-MA · 50D RVOL · VARS · ATR%</span></h1>
    <div class="sub">Generated deterministically by pure Julia from sanitized public CSVs — private Trade Journal &amp; P&amp;L never loaded.</div>
  </div>
  <div>
    <label for="symSel" class="sub">Chart Symbol: </label>
    <select id="symSel"></select>
  </div>
</header>

<div class="card">
  <h2>Ch. 2 Chart Layout — Log Candlestick, 6-MA Stack, RVOL &amp; Pocket Pivots, VARS, 50-MA ATR% Extension</h2>
  <div id="chartMain" style="height:640px;"></div>
</div>

<div class="grid2">
  <div class="card">
    <h2>Ch. 5 Situational Awareness — Market Breadth (MMTW 50% / 20% Defensive)</h2>
    <div id="chartBreadth" style="height:280px;"></div>
  </div>
  <div class="card">
    <h2>Ch. 5 / Ch. 16 — Top Themes RS_STS% (&gt;5× ATR Caution)</h2>
    <div id="chartThemes" style="height:280px;"></div>
  </div>
</div>

<div class="grid3">
  <div class="card">
    <h2>Ch. 8–9 #1 — Expectancy Matrix (-0.67R 3-Stop)</h2>
    <div id="chartExp" style="height:260px;"></div>
  </div>
  <div class="card">
    <h2>Ch. 8–9 #2 — 3-Stop (-0.67R) vs Hard (-1.0R) Equity</h2>
    <div id="chartEq" style="height:260px;"></div>
  </div>
  <div class="card">
    <h2>Ch. 8–9 #3 — R-Multiple Distribution</h2>
    <div id="chartR" style="height:260px;"></div>
  </div>
</div>

<div class="grid2">
  <div class="card">
    <h2>Ch. 8–9 #4 — Losing-Streak Drawdown Depth (%)</h2>
    <table>
      <tr><th>Consecutive Losses</th><th>0.25% Risk</th><th>0.35% Risk</th><th>0.50% Risk</th></tr>
      <tr><td>5 Losses (-0.67R avg)</td><td>-0.8%</td><td>-1.2%</td><td>-1.7%</td></tr>
      <tr><td>10 Losses (-0.67R avg)</td><td>-1.7%</td><td>-2.3%</td><td>-3.3%</td></tr>
      <tr><td>15 Losses (-0.67R avg)</td><td>-2.5%</td><td>-3.5%</td><td>-4.9%</td></tr>
      <tr><td>25 Losses (-0.67R avg)</td><td>-4.1%</td><td>-5.7%</td><td>-8.0%</td></tr>
    </table>
  </div>
  <div class="card">
    <h2>Ch. 8–9 #5 — DP-Aware Exit Thresholds (₹15.34 CDSL / Sell Day)</h2>
    <table>
      <tr><th>Risk / Trade</th><th>3-Exit DP on ₹55K</th><th>DP ≤ 10% of 1R</th><th>Active Cue @ ₹55K</th></tr>
      <tr><td>0.25%</td><td class="bad">33.5% of 1R</td><td>₹1,84,080</td><td class="warn">1-EXIT (10-DMA)</td></tr>
      <tr><td>0.35% (Selective)</td><td class="bad">23.9% of 1R</td><td>₹1,31,486</td><td class="warn">1-EXIT (10-DMA)</td></tr>
      <tr><td>0.50% (Aggressive)</td><td class="warn">16.7% of 1R</td><td>₹92,040</td><td class="warn">1-EXIT (10-DMA)</td></tr>
      <tr><td>1.00%</td><td class="good">8.4% of 1R</td><td>₹46,020</td><td class="good">3-EXIT (1/3)</td></tr>
    </table>
  </div>
</div>

<div class="card" style="margin-top:12px;">
  <h2>Ch. 8–9 #6 — Reference Guides &amp; Original Charts (External Links Only)</h2>
  <p class="sub" style="line-height:1.7;">
    <a href="https://jfsrev.substack.com/p/my-trading-tools-process-routine?open=false" target="_blank">Jeff Sun Canonical Guide (Ch. 1–16)</a> ·
    <a href="https://github.com/themantra108/jeff-sun-nse-system/blob/main/docs/guide/GUIDE_IMAGES_AND_COMMENTARY.md" target="_blank">36 Substack Chart Index &amp; 399 X Links</a> ·
    <a href="https://github.com/themantra108/jeff-sun-nse-system/blob/main/docs/guide/GUIDE_TOOLS_AND_COMMENTARY.md" target="_blank">Tools &amp; 15-Screener Map</a> ·
    <a href="https://github.com/themantra108/jeff-sun-nse-system/blob/main/docs/backtests/duckdb_walkforward_latest.md" target="_blank">5y All-India DuckDB Walk-Forward</a>
  </p>
</div>

<script>
const DATA = $(json_blob);
const BASE_LAYOUT = { paper_bgcolor:'#161b22', plot_bgcolor:'#0d1117', font:{color:'#e6edf3', size:11}, margin:{l:48,r:20,t:18,b:32}, showlegend:true, legend:{orientation:'h', y:1.05, font:{size:10}} };
const sel = document.getElementById('symSel');
DATA.symbols.forEach(s => { const o = document.createElement('option'); o.value = s; o.textContent = s; sel.appendChild(o); });

function renderSymbol(sym) {
  const d = DATA.series[sym]; if (!d) return;
  const traces = [
    { type:'candlestick', x:d.dates, open:d.open, high:d.high, low:d.low, close:d.close, name:sym, increasing:{line:{color:'#3fb950'}}, decreasing:{line:{color:'#f85149'}}, xaxis:'x', yaxis:'y' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.sma10, name:'10DMA', line:{color:'#f0883e', width:1}, xaxis:'x', yaxis:'y' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.sma20, name:'20DMA', line:{color:'#58a6ff', width:1}, xaxis:'x', yaxis:'y' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.sma50, name:'50DMA', line:{color:'#bc8cff', width:1.6}, xaxis:'x', yaxis:'y' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.sma100, name:'100DMA', line:{color:'#8b949e', width:1, dash:'dot'}, xaxis:'x', yaxis:'y' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.sma150, name:'150DMA', line:{color:'#79c0ff', width:1, dash:'dot'}, xaxis:'x', yaxis:'y' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.sma200, name:'200DMA', line:{color:'#f85149', width:1.6}, xaxis:'x', yaxis:'y' },
    { type:'bar', x:d.dates, y:d.rvol, name:'50D RVOL', marker:{color:'#388bfd66'}, xaxis:'x', yaxis:'y2' },
    { type:'scatter', mode:'markers', x:d.pp_x, y:d.pp_y, name:'Pocket Pivot', marker:{color:'#3fb950', size:6, symbol:'diamond'}, xaxis:'x', yaxis:'y2' },
    { type:'bar', x:d.dates, y:d.vars, name:'VARS vs Nifty', marker:{color:d.vars.map(v => (v||0) >= 0 ? '#3fb95099' : '#f8514999')}, xaxis:'x', yaxis:'y3' },
    { type:'scatter', mode:'lines', x:d.dates, y:d.ext50, name:'50-MA ATR× Ext', line:{color:'#d29922', width:1.5}, xaxis:'x', yaxis:'y4' },
  ];
  const layout = {
    ...BASE_LAYOUT,
    grid:{rows:4, columns:1, pattern:'independent', roworder:'top to bottom'},
    xaxis:{rangeslider:{visible:false}, gridcolor:'#21262d'},
    yaxis:{type:'log', domain:[0.46,1.0], gridcolor:'#21262d', title:'Price (log)'},
    yaxis2:{domain:[0.30,0.44], gridcolor:'#21262d', title:'RVOL×'},
    yaxis3:{domain:[0.15,0.28], gridcolor:'#21262d', title:'VARS'},
    yaxis4:{domain:[0.0,0.13], gridcolor:'#21262d', title:'ATR×'},
    shapes:[
      {type:'line', xref:'paper', x0:0, x1:1, yref:'y2', y0:1.5, y1:1.5, line:{color:'#d29922', dash:'dot', width:1}},
      ...[4,6,8,10].map(k => ({type:'line', xref:'paper', x0:0, x1:1, yref:'y4', y0:k, y1:k, line:{color:k>=6?'#f8514966':'#3fb95066', dash:'dot', width:1}})),
    ],
  };
  Plotly.newPlot('chartMain', traces, layout, {responsive:true});
}
sel.onchange = () => renderSymbol(sel.value);
if (DATA.symbols.length) renderSymbol(DATA.symbols[0]);

Plotly.newPlot('chartBreadth', [
  {type:'scatter', mode:'lines+markers', x:DATA.diary.dates, y:DATA.diary.b20, name:'%>20DMA', line:{color:'#58a6ff'}},
  {type:'scatter', mode:'lines+markers', x:DATA.diary.dates, y:DATA.diary.b50, name:'%>50DMA', line:{color:'#bc8cff'}},
  {type:'scatter', mode:'lines+markers', x:DATA.diary.dates, y:DATA.diary.b200, name:'%>200DMA', line:{color:'#3fb950'}},
], {...BASE_LAYOUT, shapes:[
  {type:'line', xref:'paper', x0:0, x1:1, y0:50, y1:50, line:{color:'#d29922', dash:'dot', width:1}},
  {type:'line', xref:'paper', x0:0, x1:1, y0:20, y1:20, line:{color:'#f85149', dash:'dot', width:1}},
]}, {responsive:true});

Plotly.newPlot('chartThemes', [{
  type:'bar', x:DATA.themes.names, y:DATA.themes.rs,
  marker:{color:DATA.themes.warn.map(w => w ? '#d29922' : '#3fb950')},
  name:'Theme RS_STS%',
}], BASE_LAYOUT, {responsive:true});

Plotly.newPlot('chartExp', [{
  type:'heatmap', x:DATA.expectancy.aw, y:DATA.expectancy.wr, z:DATA.expectancy.z,
  colorscale:[[0,'#f85149'],[0.4,'#30363d'],[1,'#3fb950']], zmid:0,
  text:DATA.expectancy.z.map(r => r.map(v => (v>=0?'+':'')+v+'R')), texttemplate:'%{text}',
}], {...BASE_LAYOUT, showlegend:false}, {responsive:true});

Plotly.newPlot('chartEq', [
  {type:'scatter', mode:'lines', x:DATA.mc.x, y:DATA.mc.eq3, name:'3-Stop (-0.67R)', line:{color:'#3fb950', width:2}},
  {type:'scatter', mode:'lines', x:DATA.mc.x, y:DATA.mc.eq1, name:'Hard (-1.0R)', line:{color:'#f85149', width:1.5, dash:'dot'}},
], BASE_LAYOUT, {responsive:true});

Plotly.newPlot('chartR', [{
  type:'histogram', x:DATA.mc.rDist, nbinsx:24, marker:{color:'#58a6ffaa'}, name:'R-Multiples',
}], {...BASE_LAYOUT, showlegend:false}, {responsive:true});
</script>
</body>
</html>"""
    mkpath(dirname(out_path))
    write(out_path, html)
    return out_path
end

if abspath(PROGRAM_FILE) == @__FILE__
    out = build_cockpit_html(
        bars_path = _parse_arg(ARGS, "--bars", ""),
        themes_path = _parse_arg(ARGS, "--themes", ""),
        diary_path = _parse_arg(ARGS, "--diary", ""),
        scans_path = _parse_arg(ARGS, "--scans", ""),
        out_path = _parse_arg(ARGS, "--out", joinpath(@__DIR__, "out", "jeff_sun_cockpit.html")),
        max_symbols = parse(Int, _parse_arg(ARGS, "--max-symbols", "12")),
    )
    println("Wrote visual cockpit: $(out)")
end
