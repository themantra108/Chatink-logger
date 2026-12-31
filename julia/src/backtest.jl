"""
Fast multi-threaded daily-bar Nifty 500 backtest simulator and parameter sweep.
Long-only CNC (JS-LONG-01), net of Zerodha delivery charges.
Uses pure typed Julia arrays for high-throughput parameter sweeps.
"""

struct BacktestTrade
    symbol::String
    side::String
    entry_date::Date
    exit_date::Date
    entry::Float64
    stop::Float64
    exit::Float64
    qty::Int
    held_days::Int
    exit_reason::String
    net_pnl::Float64
    r_multiple::Union{Float64, Nothing}
end

struct SweepRow
    stall_days::Int
    stall_r::Float64
    gap_caution::Float64
    nifty_ext_cap::Float64
    trades::Int
    wins::Int
    win_rate::Float64
    net_pnl::Float64
    avg_r::Float64
    live_default::Bool
end

function _r_multiple(entry::Float64, stop::Float64, price::Float64)::Union{Float64, Nothing}
    risk = entry - stop
    risk <= 0.0 && return nothing
    return (price - entry) / risk
end

"""
    simulate_symbol(symbol, raw_df, raw_nifty, cfg; stall_days, stall_r, gap_caution, nifty_ext_cap, start_date)

Simulate the long-only Jeff Sun CNC swing rules over daily bars using zero-slice prefix indexing.
"""
function simulate_symbol(
    symbol::AbstractString,
    raw_series::OHLCVSeries,
    raw_nifty::OHLCVSeries,
    cfg::TrackerConfig;
    stall_days::Int = cfg.rules.stall_min_days,
    stall_r::Real = cfg.rules.stall_max_r,
    gap_caution::Real = cfg.rules.nifty_gap_caution,
    nifty_ext_cap::Real = cfg.rules.nifty_extension_pause_atr,
    max_ext_cap::Union{Real, Nothing} = nothing,
    start_date::Date = Date(2021, 1, 1),
)::Vector{BacktestTrade}
    trades = BacktestTrade[]
    df = filter_valid(raw_series)
    nifty = filter_valid(raw_nifty)
    (length(df) < 220 || length(nifty) < 60) && return trades

    start_idx = findfirst(>=(start_date), df.dates)
    start_idx === nothing && return trades
    if length(df) - start_idx + 1 < 202
        return trades
    end
    df_s = slice_series(df, start_idx, length(df))

    # Precompute Nifty extension and open gap vectors indexed by date.
    n_len = length(nifty)
    n_tr = true_range(nifty)
    n_ext_by_date = Dict{Date, Float64}()
    n_gap_by_date = Dict{Date, Float64}()
    @inbounds for j in 50:n_len
        n_sma50 = sma_last(@view(nifty.close[1:j]), 50)
        n_atr = j >= 15 ? sma_last(@view(n_tr[1:j]), 14) : nothing
        if n_sma50 !== nothing && n_atr !== nothing && n_atr > 0
            n_ext_by_date[nifty.dates[j]] = (nifty.close[j] - n_sma50) / n_atr
        end
        if j >= 2 && nifty.close[j - 1] > 0
            n_gap_by_date[nifty.dates[j]] = nifty.open[j] / nifty.close[j - 1] - 1.0
        end
    end

    # Precompute true range and daily range ratio for the stock once.
    m_len = length(df_s)
    s_tr = true_range(df_s)
    s_hl_ratio = Vector{Float64}(undef, m_len)
    s_to = Vector{Float64}(undef, m_len)
    @inbounds for i in 1:m_len
        s_hl_ratio[i] = df_s.low[i] > 0 ? (df_s.high[i] / df_s.low[i] - 1.0) : NaN
        s_to[i] = df_s.close[i] * df_s.volume[i]
    end

    dispatch = dispatch_rule(cfg, "Equity"; regime = "Selective")
    risk_inr = cfg.rules.capital_inr * cfg.rules.risk_pct["Selective"]
    max_pos_inr = cfg.rules.capital_inr * cfg.rules.max_single_pos_pct
    lod_cap = cfg.rules.lod_cap_atr

    in_pos = false
    entry_i = 0
    entry_date = df_s.dates[1]
    entry_px = 0.0
    stop_px = 0.0
    qty = 0

    nifty_cursor = 1
    @inbounds for i in 220:(m_len - 1)
        day = df_s.dates[i]
        while nifty_cursor <= n_len && nifty.dates[nifty_cursor] <= day
            nifty_cursor += 1
        end
        nifty_count = nifty_cursor - 1
        nifty_count < 60 && continue

        if in_pos
            held = i - entry_i
            price = df_s.close[i]
            r_now = _r_multiple(entry_px, stop_px, price)
            reason = ""
            if df_s.low[i] <= stop_px
                price = stop_px
                reason = "stop"
            elseif held >= stall_days && r_now !== nothing && r_now < stall_r
                reason = "stall"
            elseif held >= 20
                reason = "time"
            end
            if !isempty(reason)
                pnl = net_pnl(entry_px * qty, price * qty, cfg)
                push!(
                    trades,
                    BacktestTrade(
                        String(symbol),
                        "LONG",
                        entry_date,
                        day,
                        entry_px,
                        stop_px,
                        price,
                        qty,
                        held,
                        reason,
                        pnl,
                        _r_multiple(entry_px, stop_px, price),
                    ),
                )
                in_pos = false
            end
            continue
        end

        sma50 = sma_last(@view(df_s.close[1:i]), 50)
        sma200 = sma_last(@view(df_s.close[1:i]), 200)
        sma200_20 = sma_last(@view(df_s.close[1:i]), 200; offset_from_end = 20)
        (sma50 !== nothing && sma200 !== nothing && sma200_20 !== nothing) || continue
        (df_s.close[i] > sma50 && sma50 > sma200 && sma200 > sma200_20) || continue

        adr_mean = sma_last(@view(s_hl_ratio[1:i]), 20)
        (adr_mean !== nothing && adr_mean * 100.0 >= dispatch.min_adr20_pct) || continue

        to_mean = sma_last(@view(s_to[1:i]), 20)
        (to_mean !== nothing && to_mean / 1.0e7 >= dispatch.min_liq_cr) || continue

        atr = sma_last(@view(s_tr[1:i]), 14)
        (atr !== nothing && atr > 0) || continue
        ext = (df_s.close[i] - sma50) / atr
        ext_cap = max_ext_cap === nothing ? dispatch.max_ext_50ma_atr : Float64(max_ext_cap)
        (0.0 <= ext <= ext_cap) || continue

        n_ext = get(n_ext_by_date, day, nothing)
        (n_ext !== nothing && n_ext > nifty_ext_cap) && continue
        gap = get(n_gap_by_date, day, nothing)
        (gap !== nothing && gap > gap_caution) && continue

        ep = df_s.close[i]
        sp = ep - lod_cap * atr
        (sp > 0.0 && ep > sp) || continue
        q_risk = floor(Int, risk_inr / (ep - sp))
        q_cap = floor(Int, max_pos_inr / ep)
        q = max(0, min(q_risk, q_cap))
        q >= 1 || continue

        in_pos = true
        entry_i = i
        entry_date = day
        entry_px = ep
        stop_px = sp
        qty = q
    end

    return trades
end

"""
    sweep(histories, nifty, cfg; start_date = Date(2021, 1, 1)) -> Vector{SweepRow}

Run a multi-threaded parameter grid sweep around the live `config/tracker.json` defaults.
"""
function sweep(
    histories::AbstractDict{String, <:OHLCVSeries},
    nifty::OHLCVSeries,
    cfg::TrackerConfig;
    start_date::Date = Date(2021, 1, 1),
)::Vector{SweepRow}
    sd0 = cfg.rules.stall_min_days
    sr0 = cfg.rules.stall_max_r
    g0 = cfg.rules.nifty_gap_caution
    caps = [4.0, 6.0, 7.0]
    stall_opts = [(sd0, sr0), (3, 0.5), (4, 0.5), (3, 0.25)]
    gap_opts = [g0, 0.015, 0.02]

    combos = Tuple{Int, Float64, Float64, Float64}[]
    seen = Set{Tuple{Int, Float64, Float64, Float64}}()
    for (sd, sr) in stall_opts, g in gap_opts, cap in caps
        key = (sd, sr, g, cap)
        if !(key in seen)
            push!(seen, key)
            push!(combos, key)
        end
    end

    items = collect(histories)
    rows = Vector{SweepRow}(undef, length(combos))
    Threads.@threads for idx in eachindex(combos)
        sd, sr, g, cap = combos[idx]
        all_trades = BacktestTrade[]
        for (sym, df) in items
            append!(
                all_trades,
                simulate_symbol(sym, df, nifty, cfg; stall_days = sd, stall_r = sr, gap_caution = g, nifty_ext_cap = cap, start_date = start_date),
            )
        end
        n = length(all_trades)
        wins = count(t -> t.net_pnl > 0.0, all_trades)
        net = sum(t.net_pnl for t in all_trades; init = 0.0)
        r_vals = [t.r_multiple for t in all_trades if t.r_multiple !== nothing]
        avg_r = isempty(r_vals) ? 0.0 : (sum(r_vals) / n)
        rows[idx] = SweepRow(
            sd, sr, g, cap, n, wins, n > 0 ? wins / n : 0.0,
            round(net; digits = 2), round(avg_r; digits = 3),
            sd == sd0 && sr == sr0 && abs(g - g0) < 1e-12 && cap == cfg.rules.nifty_extension_pause_atr,
        )
    end
    return rows
end

function write_backtest_reports(
    rows::AbstractVector{SweepRow},
    out_dir::AbstractString;
    universe_name::AbstractString = "nifty500",
    start_str::AbstractString = "2021-01-01",
    end_str::AbstractString = string(today()),
    symbol_count::Int = 0,
)::NamedTuple
    mkpath(out_dir)
    stamp = Dates.format(now_ist(), dateformat"yyyymmdd")
    csv_path = joinpath(out_dir, "sweep_$(stamp).csv")
    md_path = joinpath(out_dir, "sweep_$(stamp).md")
    latest_path = joinpath(out_dir, "LATEST.md")

    open(csv_path, "w") do io
        println(io, "stall_days,stall_r,gap_caution,nifty_ext_cap,trades,wins,win_rate,net_pnl,avg_r,live_default")
        for r in rows
            @printf(io, "%d,%.2f,%.4f,%.1f,%d,%d,%.4f,%.2f,%.3f,%s\n",
                r.stall_days, r.stall_r, r.gap_caution, r.nifty_ext_cap,
                r.trades, r.wins, r.win_rate, r.net_pnl, r.avg_r, r.live_default)
        end
    end

    buf = IOBuffer()
    println(buf, "# Nifty 500 backtest sweep ($(stamp)) — Julia")
    println(buf)
    println(buf, "Daily-bar approximation of the Jeff Sun NSE rules, net of Zerodha CNC charges.")
    println(buf, "This is research output. It does not change live thresholds.")
    println(buf)
    println(buf, "- Universe: $(universe_name)")
    println(buf, "- Range: $(start_str) to $(end_str)")
    println(buf, "- Symbols with history: $(symbol_count)")
    println(buf, "- Engine: Julia $(VERSION) ($(Threads.nthreads()) thread(s))")
    println(buf, "- Charges: CNC brokerage ₹0, STT 0.1% each side, DP ₹15.34 per sell day, plus exchange/SEBI/stamp/GST.")
    println(buf)
    println(buf, "| Stall days | Stall R | Gap caution | Nifty ext cap | Trades | Win rate | Net P&L | Avg R | Live default |")
    println(buf, "|---|---|---|---|---|---|---|---|---|")
    for r in rows
        @printf(buf, "| %d | %.2f | %.3f%% | %.1fx | %d | %.1f%% | %.2f | %.3f | %s |\n",
            r.stall_days, r.stall_r, r.gap_caution * 100.0, r.nifty_ext_cap,
            r.trades, r.win_rate * 100.0, r.net_pnl, r.avg_r, r.live_default ? "YES" : "")
    end
    md = takestring!(buf)
    write(md_path, md)
    write(latest_path, md)
    return (csv = csv_path, md = md_path, latest = latest_path)
end

struct ProposalComparisonRow
    label::String
    stock_ext_cap::Float64
    nifty_ext_cap::Float64
    exclude_industries::Vector{String}
    trades::Int
    wins::Int
    win_rate::Float64
    net_pnl::Float64
    avg_r::Float64
end

"""
    compare_proposed_rules(histories, nifty, cfg; industries = Dict(), start_date = Date(2021, 1, 1))

Compare live v4.0.0 defaults side-by-side against the unapplied proposals in
`docs/guide/PROPOSED_RULE_CHANGES.md` (4.0x stock ext, 6.0x/7.0x Nifty pause, Healthcare/Pharma exclusion)
without altering `config/tracker.json`.
"""
function compare_proposed_rules(
    histories::AbstractDict{String, <:OHLCVSeries},
    nifty::OHLCVSeries,
    cfg::TrackerConfig;
    industries::Dict{String, String} = Dict{String, String}(),
    start_date::Date = Date(2021, 1, 1),
)::Vector{ProposalComparisonRow}
    base_ext = dispatch_rule(cfg, "Equity"; regime = "Selective").max_ext_50ma_atr
    base_nifty = cfg.rules.nifty_extension_pause_atr
    scenarios = [
        ("Jeff original (active default)", base_ext, base_nifty, cfg.evening.exclude_industries),
        ("Legacy v4.0.0 (3.5x/4x/incl)", 3.5, 4.0, String[]),
        ("3.5x stock ext only", 3.5, base_nifty, cfg.evening.exclude_industries),
        ("4.0x Nifty pause only", base_ext, 4.0, cfg.evening.exclude_industries),
        ("7.0x Nifty pause", base_ext, 7.0, cfg.evening.exclude_industries),
        ("Include Healthcare/Pharma", base_ext, base_nifty, String[]),
    ]
    items = collect(histories)
    results = Vector{ProposalComparisonRow}(undef, length(scenarios))
    Threads.@threads for idx in eachindex(scenarios)
        label, s_ext, n_ext, excl = scenarios[idx]
        all_trades = BacktestTrade[]
        for (sym, df) in items
            ind = get(industries, sym, "")
            !isempty(excl) && _industry_excluded(ind, excl) && continue
            append!(
                all_trades,
                simulate_symbol(sym, df, nifty, cfg; nifty_ext_cap = n_ext, max_ext_cap = s_ext, start_date = start_date),
            )
        end
        n = length(all_trades)
        wins = count(t -> t.net_pnl > 0.0, all_trades)
        net = sum(t.net_pnl for t in all_trades; init = 0.0)
        r_vals = [t.r_multiple for t in all_trades if t.r_multiple !== nothing]
        avg_r = isempty(r_vals) ? 0.0 : sum(r_vals) / n
        results[idx] = ProposalComparisonRow(
            label, s_ext, n_ext, excl, n, wins, n > 0 ? wins / n : 0.0,
            round(net; digits = 2), round(avg_r; digits = 3),
        )
    end
    return results
end

