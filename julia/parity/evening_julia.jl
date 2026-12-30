using JSON3
using NseTracker

function analysis_dict(payload::EveningPayload)
    a = payload.analysis
    return Dict(
        "asOf" => string(a.as_of),
        "valid_n" => a.valid_n,
        "uniN" => a.uni_n,
        "niftyClose" => a.nifty_close,
        "ewRatio" => a.ew_ratio,
        "pct20" => a.pct20,
        "pct50" => a.pct50,
        "pct200" => a.pct200,
        "nh" => a.nh,
        "nl" => a.nl,
        "notes" => a.notes,
        "failNote" => a.fail_note,
        "regime" => a.regime,
        "niftyStreak" => a.nifty_streak,
        "candidates" => [c.symbol for c in a.candidates],
        "candMat" => a.cand_mat,
        "indMat" => a.ind_mat,
        "rsMat" => a.rs_mat,
        "screenMat" => a.screen_mat,
        "industries" => [
            Dict(
                "Industry" => r.industry,
                "Stocks" => r.stocks,
                "Pct_Gt_50DMA" => r.pct_gt_50dma,
                "Pct_Gt_20DMA" => r.pct_gt_20dma,
                "Med_1M_Ret" => r.med_1m_ret,
                "Med_3M_Ret" => r.med_3m_ret,
                "Rank" => r.rank,
            ) for r in a.industries
        ],
    )
end

function main()
    fixture_dir = if length(ARGS) >= 1
        ARGS[1]
    else
        joinpath(@__DIR__, "..", "test", "fixtures", "evening")
    end
    out_path = length(ARGS) >= 2 ? ARGS[2] : joinpath(fixture_dir, "julia_evening.json")
    cfg = load_config()
    universe = load_universe_csv(joinpath(fixture_dir, "universe.csv"))
    payload = run_evening(
        cfg;
        fetcher=fixture_fetcher(fixture_dir),
        universe=universe,
        scanner_symbols=["AAA", "NIFTYBEES"],
        prefer_nse=false,
    )
    open(out_path, "w") do io
        return JSON3.write(io, analysis_dict(payload))
    end
    return println("wrote ", out_path)
end

main()
