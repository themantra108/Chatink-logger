"""
Evening Nifty 500 scan analytics: breadth, equal-weight ratio, industry RS ranking,
Stage 2 candidate screening, RS_STS% / RS Thrust, and R84/R90/R95/R85 flags.
Implements:
  JS-SCREEN-01, JS-SCREEN-02, JS-SCREEN-03, JS-SCREEN-04,
  JS-RS-01, JS-BREADTH-01, JS-EQ-01, JS-STREAK-01.
"""

struct IndustryRank
    rank::Int
    industry::String
    stocks::Int
    pct_gt_50dma::Float64
    pct_gt_20dma::Float64
    med_1m_ret::Union{Float64, Nothing}
    med_3m_ret::Union{Float64, Nothing}
end

struct CandidateRow
    rank::Int
    symbol::String
    industry::String
    date::Date
    close::Float64
    adr20_pct::Float64
    atr14::Float64
    ext_50ma_atr::Float64
    avg_to_cr::Float64
    rvol20::Union{Float64, Nothing}
    rs_1m_vs_nifty::Union{Float64, Nothing}
    ret_3m_pct::Union{Float64, Nothing}
    off_52w_high_pct::Union{Float64, Nothing}
    ticket_note::String
    rs_sts::Union{Float64, Nothing}
    rs_thrust::Union{Float64, Nothing}
    screens::ScreenFlags
    ibd_rs_rating::Union{Int, Nothing}
    lod_atr_ratio::Union{Float64, Nothing}
    vars_daily_21::Union{Float64, Nothing}
    vars_daily_50::Union{Float64, Nothing}
end

CandidateRow(
    rank, symbol, industry, date, close, adr20_pct, atr14, ext_50ma_atr, avg_to_cr,
    rvol20, rs_1m_vs_nifty, ret_3m_pct, off_52w_high_pct, ticket_note, rs_sts, rs_thrust, screens,
) = CandidateRow(
    rank, symbol, industry, date, close, adr20_pct, atr14, ext_50ma_atr, avg_to_cr,
    rvol20, rs_1m_vs_nifty, ret_3m_pct, off_52w_high_pct, ticket_note, rs_sts, rs_thrust, screens,
    nothing, nothing, nothing, nothing,
)

struct EveningResult
    as_of::Date
    valid_n::Int
    universe_n::Int
    nifty_close::Union{Float64, Nothing}
    ew_ratio::Union{Float64, Nothing}
    pct20::Float64
    pct50::Float64
    pct200::Float64
    nh_52w::Int
    nl_52w::Int
    nifty_streak::Union{Int, Nothing}
    industries::Vector{IndustryRank}
    candidates::Vector{CandidateRow}
    regime::String
    notes::String
    failed::Vector{Tuple{String, String}}
end

function _ticket_note(price::Float64, cfg::TrackerConfig)::String
    r = cfg.rules
    price <= r.ticket_size_soft_cap_inr && return "OK (<=₹1,500)"
    mid_cap = r.capital_inr * r.max_single_pos_pct / 3.0
    price <= mid_cap && return "Mid (3-stop ok)"
    return "High (>₹4,583, <3 sh)"
end

function _industry_excluded(industry::AbstractString, excluded::AbstractVector{<:AbstractString})::Bool
    isempty(excluded) && return false
    low_ind = lowercase(strip(industry))
    return any(tok -> occursin(lowercase(strip(tok)), low_ind), excluded)
end

"""
    analyse_evening(metrics, benchmarks, cfg; failed = [], universe_n = length(metrics), exclude_industries = [], max_ext_override = nothing) -> EveningResult

Compute the complete evening Market Diary, industry RS rankings, and ranked Stage 2 candidate list.
"""
function analyse_evening(
    stock_rows::AbstractVector{StockMetrics},
    benchmarks::AbstractDict{String, <:OHLCVSeries},
    cfg::TrackerConfig;
    failed::Vector{Tuple{String, String}} = Tuple{String, String}[],
    universe_n::Int = length(stock_rows),
    exclude_industries::AbstractVector{<:AbstractString} = cfg.evening.exclude_industries,
    max_ext_override::Union{Real, Nothing} = nothing,
)::EveningResult
    isempty(stock_rows) && throw(CoverageError(0, universe_n, cfg.evening.min_coverage, "No stocks fetched; aborting evening analysis."))

    counts = Dict{Date, Int}()
    for row in stock_rows
        counts[row.date] = get(counts, row.date, 0) + 1
    end
    as_of = first(sort(collect(counts); by = p -> (-p.second, p.first))).first
    valid = [r for r in stock_rows if abs(Dates.value(as_of - r.date)) <= 3]

    if universe_n >= cfg.evening.min_coverage && length(valid) < cfg.evening.min_coverage
        throw(CoverageError(length(valid), universe_n, cfg.evening.min_coverage, "Fetched coverage below min_coverage."))
    end

    nifty = get(benchmarks, cfg.benchmarks.nifty, nothing)
    nifty_close = (nifty !== nothing && !isempty(nifty)) ? round(nifty.close[end]; digits = 2) : nothing
    nifty_ret_1m = 0.0
    if nifty !== nothing && length(nifty) >= 22
        nifty_ret_1m = (nifty.close[end] / nifty.close[end - 21] - 1.0) * 100.0
    end

    ew = get(benchmarks, cfg.benchmarks.equal_weight, nothing)
    nb = get(benchmarks, cfg.benchmarks.niftybees, nothing)
    ew_ratio = (ew !== nothing && nb !== nothing && !isempty(ew) && !isempty(nb) && nb.close[end] > 0) ?
               round(ew.close[end] / nb.close[end]; digits = 4) : nothing

    n_valid = length(valid)
    pct20 = round(count(r -> r.above_20dma, valid) / n_valid * 100.0; digits = 1)
    pct50 = round(count(r -> r.above_50dma, valid) / n_valid * 100.0; digits = 1)
    pct200 = round(count(r -> r.above_200dma, valid) / n_valid * 100.0; digits = 1)
    nh = count(r -> r.is_52w_nh, valid)
    nl = count(r -> r.is_52w_nl, valid)

    groups = Dict{String, Vector{StockMetrics}}()
    for r in valid
        push!(get!(groups, r.industry, StockMetrics[]), r)
    end
    raw_ind = IndustryRank[]
    for (ind, rows) in groups
        r1 = [r.ret_1m_pct for r in rows if r.ret_1m_pct !== nothing]
        r3 = [r.ret_3m_pct for r in rows if r.ret_3m_pct !== nothing]
        push!(
            raw_ind,
            IndustryRank(
                0,
                ind,
                length(rows),
                round(count(r -> r.above_50dma, rows) / length(rows) * 100.0; digits = 1),
                round(count(r -> r.above_20dma, rows) / length(rows) * 100.0; digits = 1),
                isempty(r1) ? nothing : round(median(r1); digits = 2),
                isempty(r3) ? nothing : round(median(r3); digits = 2),
            ),
        )
    end
    sort!(raw_ind; by = x -> (-x.pct_gt_50dma, -(x.med_1m_ret === nothing ? -1e18 : x.med_1m_ret), x.industry))
    industries = [
        IndustryRank(i, x.industry, x.stocks, x.pct_gt_50dma, x.pct_gt_20dma, x.med_1m_ret, x.med_3m_ret)
        for (i, x) in enumerate(raw_ind)
    ]

    rule = dispatch_rule(cfg, "Equity")
    max_ext = max_ext_override === nothing ? rule.max_ext_50ma_atr : Float64(max_ext_override)
    rs_map = Dict{String, Union{Float64, Nothing}}()
    for r in valid
        rs_map[r.symbol] = r.ret_1m_pct === nothing ? nothing : (r.ret_1m_pct - nifty_ret_1m)
    end

    filtered = [
        r for r in valid if
        r.stage2 &&
        !is_health_pharma_excluded(r.symbol, r.industry, exclude_industries) &&
        r.adr20_pct !== nothing && r.adr20_pct >= rule.min_adr20_pct &&
        r.avg_to_cr !== nothing && r.avg_to_cr >= rule.min_liq_cr &&
        r.ext_50ma_atr !== nothing && 0.0 <= r.ext_50ma_atr <= max_ext
    ]
    sort!(
        filtered;
        by = r -> (
            -(get(rs_map, r.symbol, nothing) === nothing ? -1e18 : rs_map[r.symbol]),
            -(r.adr20_pct === nothing ? -1e18 : r.adr20_pct),
            r.symbol,
        ),
    )
    capped = length(filtered) > cfg.evening.max_candidates ? filtered[1:cfg.evening.max_candidates] : filtered

    ibd_raw = Dict{String, Float64}()
    for r in valid
        raw_v = ibd_rs_raw(r.history)
        raw_v !== nothing && (ibd_raw[r.symbol] = raw_v)
    end
    ibd_map = ibd_rs_ratings(ibd_raw)

    candidates = CandidateRow[]
    for (i, r) in enumerate(capped)
        sts, thrust = nifty !== nothing ? rs_rankings(r.history, nifty) : (nothing, nothing)
        sc = compute_screens(r.history)
        atr_v = r.atr14 === nothing ? 0.0 : r.atr14
        lod_atr = (atr_v > 0.0 && !isempty(r.history.low)) ? round((r.close - r.history.low[end]) / atr_v; digits = 3) : nothing
        vd21 = nifty !== nothing ? vars_daily_atr(r.history, nifty; window = 21) : nothing
        vd50 = nifty !== nothing ? vars_daily_atr(r.history, nifty; window = 50) : nothing
        push!(
            candidates,
            CandidateRow(
                i,
                r.symbol,
                r.industry,
                r.date,
                r.close,
                r.adr20_pct,
                atr_v,
                r.ext_50ma_atr,
                r.avg_to_cr,
                r.rvol20,
                get(rs_map, r.symbol, nothing),
                r.ret_3m_pct,
                r.off_52w_high_pct,
                _ticket_note(r.close, cfg),
                sts,
                thrust,
                sc,
                get(ibd_map, r.symbol, nothing),
                lod_atr,
                vd21,
                vd50,
            ),
        )
    end

    top_bits = [x for x in industries if x.stocks >= 5]
    top_ind = join([@sprintf("%s (%.0f%% >50D)", x.industry, x.pct_gt_50dma) for x in top_bits[1:min(2, end)]], ", ")
    notes = @sprintf(">50D: %.1f%% | >200D: %.1f%% | Stage2 Cand: %d | Top Ind: %s [auto, as-of %s]", pct50, pct200, length(candidates), top_ind, as_of)
    streak = nifty !== nothing ? nifty_up_streak(nifty.close) : nothing

    return EveningResult(
        as_of,
        n_valid,
        universe_n,
        nifty_close,
        ew_ratio,
        pct20,
        pct50,
        pct200,
        nh,
        nl,
        streak,
        industries,
        candidates,
        cfg.rules.active_regime,
        notes,
        failed,
    )
end
