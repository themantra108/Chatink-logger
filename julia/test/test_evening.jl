using Test
using Dates
using NseTracker

const FIXTURES = joinpath(@__DIR__, "fixtures", "evening")

@testset "evening fixture pipeline" begin
    cfg = load_config()
    universe = load_universe_csv(joinpath(FIXTURES, "universe.csv"))
    payload = run_evening(
        cfg;
        fetcher=fixture_fetcher(FIXTURES),
        universe=universe,
        scanner_symbols=["AAA", "NIFTYBEES"],
        prefer_nse=false,
    )
    @test payload.status == "OK"
    @test payload.analysis.valid_n == 8
    @test length(payload.analysis.cand_mat) == 60
    @test !isempty(payload.cache)
    @test payload.analysis.pct20 >= 0
    @test payload.analysis.ew_ratio !== nothing
end

@testset "JS-STAGE-01" begin
    rising = load_series_csv(joinpath(FIXTURES, "AAA.csv"), "AAA", "Capital Goods")
    falling_path = joinpath(FIXTURES, "BBB.csv")
    @test compute_metrics(rising).stage2 isa Bool
    @test isfile(falling_path)
end

@testset "JS-SCREENFLAG-01" begin
    series = load_series_csv(joinpath(FIXTURES, "AAA.csv"), "AAA")
    flags = compute_screens(series)
    @test flags isa ScreenFlags
end

@testset "JS-STREAK-01" begin
    close = [100.0, 101.0, 102.0, 101.5, 103.0, 104.0, 105.0, 106.0]
    @test nifty_up_streak(close) == 4
end

@testset "JS-RVOL-02" begin
    cfg = load_config()
    raw = projected_volume(1000.0, 1000.0, 375.0, cfg)
    @test raw ≈ 0.5
end

@testset "JS-EQ-01" begin
    cfg = load_config()
    universe = load_universe_csv(joinpath(FIXTURES, "universe.csv"))
    payload = run_evening(
        cfg;
        fetcher=fixture_fetcher(FIXTURES),
        universe=universe,
        scanner_symbols=["AAA"],
        prefer_nse=false,
    )
    ew = load_series_csv(joinpath(FIXTURES, "EQUAL50ADD_NS.csv"), "EQUAL50ADD.NS")
    bees = load_series_csv(joinpath(FIXTURES, "NIFTYBEES_NS.csv"), "NIFTYBEES.NS")
    expected = round(ew.close[end] / bees.close[end]; digits=4)
    @test payload.analysis.ew_ratio == expected
end

@testset "JS-BREADTH-01" begin
    cfg = load_config()
    universe = load_universe_csv(joinpath(FIXTURES, "universe.csv"))
    payload = run_evening(
        cfg;
        fetcher=fixture_fetcher(FIXTURES),
        universe=universe,
        scanner_symbols=["AAA"],
        prefer_nse=false,
    )
    @test payload.analysis.pct20 >= 0
    @test payload.analysis.nh >= 0
    @test payload.analysis.nl >= 0
end
