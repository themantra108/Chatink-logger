"""Evening Nifty 500 scan. Same filters, RS rank, screens, and diary fields as Python."""

py_round(x::Float64, digits::Int) = round(x; digits=digits)
neg_or(x::Nothing, fallback::Float64) = fallback
neg_or(x::Float64, fallback::Float64) = -x

function round_or_blank(value::MaybeF64, digits::Int)
    value === nothing && return ""
    isfinite(value) || return ""
    return py_round(value, digits)
end

function ticket_label(px::Float64, cfg::TrackerConfig)::String
    rules = cfg.rules
    px <= rules.ticket_size_soft_cap_inr && return "OK (<=₹1,500)"
    px <= rules.capital_inr * rules.max_single_pos_pct / 3.0 && return "Mid (3-stop ok)"
    return "High (>₹4,583, <3 sh)"
end

function _median(xs::Vector{Float64})::Float64
    isempty(xs) && throw(DataError("median of empty"))
    ys = sort(xs)
    n = length(ys)
    if isodd(n)
        return ys[(n + 1) ÷ 2]
    end
    return (ys[n ÷ 2] + ys[n ÷ 2 + 1]) / 2
end

struct IndustryRow
    industry::String
    stocks::Int
    pct_gt_50dma::Float64
    pct_gt_20dma::Float64
    med_1m_ret::MaybeF64
    med_3m_ret::MaybeF64
    rank::Int
end

struct EveningAnalysis
    as_of::Date
    valid_n::Int
    uni_n::Int
    nifty_close::Union{Float64,String,Nothing}
    ew_ratio::Union{Float64,String,Nothing}
    pct20::Float64
    pct50::Float64
    pct200::Float64
    nh::Int
    nl::Int
    industries::Vector{IndustryRow}
    candidates::Vector{Metrics}
    cand_mat::Vector{Vector{Any}}
    ind_mat::Vector{Vector{Any}}
    rs_mat::Vector{Vector{Any}}
    screen_mat::Vector{Vector{Any}}
    notes::String
    fail_note::String
    regime::String
    nifty_streak::Union{Int,Nothing}
    failed::Vector{Tuple{String,String}}
end

function analyse_evening(
    stock_rows::Vector{Metrics},
    bench::Dict{String,DailySeries},
    cfg::TrackerConfig;
    failed::Vector{Tuple{String,String}}=Tuple{String,String}[],
    universe_n::Union{Int,Nothing}=nothing,
)::EveningAnalysis
    isempty(stock_rows) && throw(DataError("No stocks fetched; not overwriting the sheet."))
    counts = Dict{Date,Int}()
    for r in stock_rows
        counts[r.date] = get(counts, r.date, 0) + 1
    end
    as_of = first(sort(collect(counts); by=kv -> (-kv[2], kv[1]))).first
    # most_common: highest count, Python Counter is insertion-stable; dates equal counts keep first seen.
    best_n = 0
    as_of = stock_rows[1].date
    seen_order = Date[]
    for r in stock_rows
        r.date in seen_order || push!(seen_order, r.date)
    end
    for d in seen_order
        c = counts[d]
        if c > best_n
            best_n = c
            as_of = d
        end
    end

    valid = Metrics[r for r in stock_rows if abs((as_of - r.date).value) <= 3]
    uni_n = universe_n === nothing ? length(stock_rows) : universe_n
    if length(valid) < cfg.evening.min_coverage &&
        universe_n !== nothing &&
        universe_n >= cfg.evening.min_coverage
        throw(CoverageError(length(valid), uni_n))
    end

    nifty = get(bench, "^NSEI", nothing)
    nifty_close =
        (nifty !== nothing && length(nifty) > 0) ? py_round(nifty.close[end], 2) : nothing
    nifty_ret_1m = 0.0
    if nifty !== nothing && length(nifty) >= 22
        nifty_ret_1m = (nifty.close[end] / nifty.close[end - 21] - 1.0) * 100.0
    end
    ew = get(bench, "EQUAL50ADD.NS", nothing)
    nb = get(bench, "NIFTYBEES.NS", nothing)
    ew_ratio = nothing
    if ew !== nothing && nb !== nothing && length(ew) > 0 && length(nb) > 0
        ew_ratio = py_round(ew.close[end] / nb.close[end], 4)
    end

    valid = Metrics[
        with_rs(r, r.ret_1m_pct === nothing ? nothing : r.ret_1m_pct - nifty_ret_1m) for
        r in valid
    ]

    mean_bool(pred) = count(pred, valid) / length(valid)
    pct20 = py_round(mean_bool(r -> r.above_20dma) * 100.0, 1)
    pct50 = py_round(mean_bool(r -> r.above_50dma) * 100.0, 1)
    pct200 = py_round(mean_bool(r -> r.above_200dma) * 100.0, 1)
    nh = count(r -> r.is_52w_nh, valid)
    nl = count(r -> r.is_52w_nl, valid)

    groups = Dict{String,Vector{Metrics}}()
    group_order = String[]
    for row in valid
        if !haskey(groups, row.industry)
            groups[row.industry] = Metrics[]
            push!(group_order, row.industry)
        end
        push!(groups[row.industry], row)
    end
    industries = IndustryRow[]
    for industry in group_order
        rows = groups[industry]
        rets1 = Float64[r.ret_1m_pct for r in rows if r.ret_1m_pct !== nothing]
        rets3 = Float64[r.ret_3m_pct for r in rows if r.ret_3m_pct !== nothing]
        push!(
            industries,
            IndustryRow(
                industry,
                length(rows),
                py_round(count(r -> r.above_50dma, rows) / length(rows) * 100.0, 1),
                py_round(count(r -> r.above_20dma, rows) / length(rows) * 100.0, 1),
                isempty(rets1) ? nothing : py_round(_median(rets1), 2),
                isempty(rets3) ? nothing : py_round(_median(rets3), 2),
                0,
            ),
        )
    end
    indexed = collect(enumerate(industries))
    sort!(
        indexed;
        by=item -> (-item[2].pct_gt_50dma, neg_or(item[2].med_1m_ret, 1e18), item[1]),
    )
    industries = IndustryRow[
        IndustryRow(
            row.industry,
            row.stocks,
            row.pct_gt_50dma,
            row.pct_gt_20dma,
            row.med_1m_ret,
            row.med_3m_ret,
            i,
        ) for (i, (_, row)) in enumerate(indexed)
    ]

    dispatch = dispatch_rule(cfg.dispatch, EquityKind(), cfg.rules.active_regime)
    cands = Metrics[
        r for r in valid if r.stage2 &&
            r.adr20_pct !== nothing &&
            r.adr20_pct >= dispatch.min_adr20_pct &&
            r.avg_to_cr !== nothing &&
            r.avg_to_cr >= dispatch.min_liq_cr &&
            r.ext_50ma_atr !== nothing &&
            0.0 <= r.ext_50ma_atr <= dispatch.max_ext_50ma_atr
    ]
    cand_indexed = collect(enumerate(cands))
    sort!(
        cand_indexed;
        by=item -> (
            neg_or(item[2].rs_1m_vs_nifty, 1e18),
            neg_or(item[2].adr20_pct, 1e18),
            item[1],
        ),
    )
    cands = Metrics[row for (_, row) in cand_indexed]
    length(cands) > cfg.evening.max_candidates &&
        (cands = cands[1:cfg.evening.max_candidates])

    rs_rows = Tuple{String,MaybeF64,MaybeF64}[]
    screened = Metrics[]
    for row in cands
        sts, thrust =
            nifty === nothing ? (nothing, nothing) : rs_rankings(row.history, nifty)
        push!(rs_rows, (row.symbol, sts, thrust))
        push!(screened, with_screens(row, compute_screens(row.history)))
    end
    cands = screened

    fail_note = isempty(failed) ? "0 failed" : "$(length(failed)) failed"
    top_bits = IndustryRow[r for r in industries if r.stocks >= 5][1:min(2, count(r -> r.stocks >= 5, industries))]
    top_ind = join(
        ["$(r.industry) ($(@sprintf("%.0f", r.pct_gt_50dma))% >50D)" for r in top_bits],
        ", ",
    )
    notes = ">50D: $(pct50)% | >200D: $(pct200)% | Stage2 Cand: $(length(cands)) | Top Ind: $(top_ind) [auto, as-of $(as_of)]"

    cand_mat = Vector{Any}[]
    for i in 1:60
        if i <= length(cands)
            r = cands[i]
            push!(
                cand_mat,
                Any[
                    i,
                    r.symbol,
                    r.industry,
                    round_or_blank(r.close, 2),
                    @sprintf("%.2f%%", r.adr20_pct),
                    round_or_blank(r.atr14, 2),
                    @sprintf("%.2fx", r.ext_50ma_atr),
                    round_or_blank(r.avg_to_cr, 1),
                    r.rvol20 === nothing ? "" : @sprintf("%.2fx", r.rvol20),
                    if r.rs_1m_vs_nifty === nothing
                        ""
                    else
                        py_round(r.rs_1m_vs_nifty / 100.0, 4)
                    end,
                    r.ret_3m_pct === nothing ? "" : py_round(r.ret_3m_pct / 100.0, 4),
                    if r.off_52w_high_pct === nothing
                        ""
                    else
                        py_round(r.off_52w_high_pct / 100.0, 4)
                    end,
                    ticket_label(r.close, cfg),
                    "Yahoo EOD ($(r.date))",
                ],
            )
        else
            push!(cand_mat, Any["" for _ in 1:14])
        end
    end

    ind_mat = Vector{Any}[]
    for i in 1:25
        if i <= length(industries)
            q = industries[i]
            push!(
                ind_mat,
                Any[
                    q.rank,
                    q.industry,
                    q.stocks,
                    @sprintf("%.1f%%", q.pct_gt_50dma),
                    @sprintf("%.1f%%", q.pct_gt_20dma),
                    q.med_1m_ret === nothing ? "" : py_round(q.med_1m_ret / 100.0, 4),
                    q.med_3m_ret === nothing ? "" : py_round(q.med_3m_ret / 100.0, 4),
                ],
            )
        else
            push!(ind_mat, Any["" for _ in 1:7])
        end
    end

    rs_mat = Vector{Any}[Any["RS_STS% (25D)", "RS Thrust Rate %"]]
    screen_mat = Vector{Any}[Any[
        "R84 Tight (5EMA)", "R90 Daily Tight*", "R95 Harami+ADR*", "R85 Reversal"
    ]]
    for i in 1:60
        if i <= length(rs_rows)
            sts = rs_rows[i][2]
            thrust = rs_rows[i][3]
            push!(
                rs_mat,
                Any[
                    sts === nothing ? "" : py_round(sts, 4),
                    thrust === nothing ? "" : py_round(thrust, 4),
                ],
            )
            sc = cands[i].screens
            push!(screen_mat, Any[sc.r84, sc.r90, sc.r95, sc.r85])
        else
            push!(rs_mat, Any["", ""])
            push!(screen_mat, Any["", "", "", ""])
        end
    end

    streak = nifty === nothing ? nothing : nifty_up_streak(nifty.close)
    return EveningAnalysis(
        as_of,
        length(valid),
        uni_n,
        nifty_close,
        ew_ratio,
        pct20,
        pct50,
        pct200,
        nh,
        nl,
        industries,
        cands,
        cand_mat,
        ind_mat,
        rs_mat,
        screen_mat,
        notes,
        fail_note,
        regime_name(cfg.rules.active_regime),
        streak,
        failed,
    )
end

struct CacheRow
    symbol::String
    industry::String
    date::Union{Date,Nothing}
    close::MaybeF64
    sma50::MaybeF64
    sma200::MaybeF64
    atr14::MaybeF64
    adr20_pct::MaybeF64
    avg_vol20::MaybeF64
    avg_rupee_vol20::MaybeF64
    status::String
    err::String
end

struct EveningPayload
    job::String
    version::String
    status::String
    run_ist::String
    source::String
    delay_label::String
    analysis::EveningAnalysis
    cache::Vector{CacheRow}
    scanner_rows::Vector{Metrics}
    histories::Dict{String,DailySeries}
end

function _map_fetch(
    symbols::Vector{String}, fetch
)::Dict{String,Union{DailySeries,Exception}}
    out = Dict{String,Union{DailySeries,Exception}}()
    lock = ReentrantLock()
    Threads.@threads for i in eachindex(symbols)
        sym = symbols[i]
        result = try
            fetch(sym)
        catch err
            err
        end
        Base.lock(lock) do
            out[sym] = result
        end
    end
    return out
end

function run_evening(
    cfg::TrackerConfig;
    fetcher=nothing,
    universe::Union{Vector{Tuple{String,String}},Nothing}=nothing,
    scanner_symbols::Union{Vector{String},Nothing}=nothing,
    prefer_nse::Bool=true,
    drop_session_day::Union{Date,Nothing}=nothing,
)::EveningPayload
    raw_fetch =
        fetcher === nothing ? (sym -> fetch_daily(sym, cfg.evening.yahoo_range)) : fetcher
    parallel = fetcher === nothing

    function fetch(sym::AbstractString)::DailySeries
        df = raw_fetch(String(sym))
        drop_session_day === nothing && return df
        return drop_session(df, drop_session_day)
    end

    source = "provided universe"
    if universe === nothing
        universe, source = load_universe(; prefer_nse=prefer_nse)
    end
    scanner_symbols =
        scanner_symbols === nothing ? copy(cfg.scanner_symbols) : scanner_symbols

    bench = Dict{String,DailySeries}()
    for ysym in ("^NSEI", "EQUAL50ADD.NS", "NIFTYBEES.NS")
        try
            bench[ysym] = fetch(ysym)
        catch
            continue
        end
    end

    rows = Metrics[]
    failed = Tuple{String,String}[]
    scanner_rows = Metrics[]
    histories = Dict{String,DailySeries}()
    uni_set = Set(sym for (sym, _) in universe)
    fetched = Dict{String,Union{DailySeries,Exception}}()
    if parallel
        fetched = _map_fetch(String[sym for (sym, _) in universe], fetch)
    end
    for (sym, industry) in universe
        try
            df = parallel ? fetched[sym] : fetch(sym)
            df isa Exception && throw(df)
            df = DailySeries(sym, industry, _bars_of(df))
            histories[sym] = df
            met = with_screens(compute_metrics(df), compute_screens(df))
            push!(rows, met)
        catch err
            msg = sprint(showerror, err)
            push!(failed, (sym, msg[1:min(80, lastindex(msg))]))
        end
    end

    for sym in cfg.sector_etfs
        (sym in keys(histories) || sym in uni_set) && continue
        try
            histories[sym] = fetch(sym)
        catch
            continue
        end
    end

    missing_scanner = Tuple{String,String}[]
    for sym in scanner_symbols
        if sym in uni_set
            match = findfirst(r -> r.symbol == sym, rows)
            match !== nothing && push!(scanner_rows, rows[match])
            continue
        end
        try
            df = fetch(sym)
            histories[sym] = df
            push!(scanner_rows, compute_metrics(df))
        catch err
            msg = sprint(showerror, err)
            push!(missing_scanner, (sym, msg[1:min(80, lastindex(msg))]))
        end
    end

    analysis_cfg = cfg
    if length(universe) < cfg.evening.min_coverage
        coverage_floor = max(1, Int(Base.floor(length(universe) * 0.8)))
        analysis_cfg = TrackerConfig(
            cfg.version,
            cfg.timezone,
            cfg.session,
            cfg.rules,
            cfg.dispatch,
            cfg.charges,
            EveningSettings(
                coverage_floor,
                cfg.evening.chunk,
                cfg.evening.max_candidates,
                cfg.evening.yahoo_range,
            ),
            cfg.live,
            cfg.holidays,
            cfg.scanner_symbols,
            cfg.sector_etfs,
            cfg.benchmarks,
            cfg.outputs,
        )
    end

    analysis = analyse_evening(
        rows, bench, analysis_cfg; failed=failed, universe_n=length(universe)
    )
    run_ist = format_run_ist()
    cache = CacheRow[]
    by_sym = Dict(r.symbol => r for r in rows)
    for r in scanner_rows
        get!(by_sym, r.symbol, r)
    end
    order = vcat(
        scanner_symbols, String[r.symbol for r in rows if !(r.symbol in scanner_symbols)]
    )
    seen = Set{String}()
    missing_map = Dict(missing_scanner)
    for sym in order
        sym in seen && continue
        push!(seen, sym)
        r = get(by_sym, sym, nothing)
        if r === nothing
            push!(
                cache,
                CacheRow(
                    sym,
                    "",
                    nothing,
                    nothing,
                    nothing,
                    nothing,
                    nothing,
                    nothing,
                    nothing,
                    nothing,
                    "NOT FETCHED",
                    get(missing_map, sym, ""),
                ),
            )
            continue
        end
        push!(
            cache,
            CacheRow(
                sym,
                r.industry,
                r.date,
                r.close,
                r.sma50,
                r.sma200,
                r.atr14,
                r.adr20_pct,
                r.avg_vol20,
                r.avg_rupee_vol20,
                "OK",
                "",
            ),
        )
    end

    return EveningPayload(
        "evening",
        cfg.version,
        "OK",
        run_ist,
        source *
        (drop_session_day === nothing ? " + Yahoo EOD" : " + Yahoo previous-session EOD"),
        "EOD Yahoo Finance daily bars (not a live quote).",
        analysis,
        cache,
        scanner_rows,
        merge(bench, histories),
    )
end

function _bars_of(series::DailySeries)::Vector{Bar}
    return Bar[
        Bar(
            series.dates[i],
            series.open[i],
            series.high[i],
            series.low[i],
            series.close[i],
            series.volume[i],
        ) for i in eachindex(series.dates)
    ]
end

function fixture_fetcher(dir::AbstractString)
    return function (sym::String)
        path = joinpath(dir, fixture_stem(sym) * ".csv")
        if !isfile(path) && endswith(sym, ".NS")
            path = joinpath(dir, fixture_stem(replace(sym, ".NS" => "")) * ".csv")
        end
        isfile(path) || throw(FetchError(sym, "missing fixture"))
        return load_series_csv(path, sym, "")
    end
end

function load_universe_csv(path::AbstractString)::Vector{Tuple{String,String}}
    rows = Tuple{String,String}[]
    lines = readlines(path)
    for line in lines[2:end]
        isempty(strip(line)) && continue
        cols = _split_csv_line(line)
        length(cols) < 2 && continue
        push!(rows, (String(strip(cols[1])), String(strip(cols[2]))))
    end
    return rows
end
