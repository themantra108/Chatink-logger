using Test
using Dates
using TimeZones
using NseTracker
using Aqua
using JET

@testset "NseTracker" begin
    @testset "config loads typed thresholds from tracker.json" begin
        cfg = load_config()
        @test cfg.version == "v4.0.0"
        @test cfg.rules.active_regime isa Selective
        @test cfg.rules.lod_cap_atr == 0.60
        @test cfg.rules.min_rvol == 1.5
        @test cfg.rules.capital_inr == 55000
        @test cfg.evening.min_coverage == 450
        rule = dispatch_rule(cfg.dispatch, EquityKind(), Selective())
        @test rule.max_ext_50ma_atr == 3.5
        @test rule.min_liq_cr == 15.0
        @test rule.require_rvol
        etf = dispatch_rule(cfg.dispatch, EquityETF(), Selective())
        @test !etf.require_rvol
        @test risk_pct(cfg.rules) == 0.0035
        @test output_enabled(cfg, :scan_candidates, :csv)
        @test output_enabled(cfg, :scan_candidates, :sheet_api)
    end

    @testset "JS-HOLIDAY-01" begin
        holidays = [Date(2027, 1, 26)]
        @test is_trading_day(Date(2027, 1, 26), holidays) == false
        @test is_trading_day(Date(2026, 12, 30), holidays) == true
        @test is_weekend(Date(2026, 12, 26))
    end

    @testset "JS-SESSION-01" begin
        cfg = load_config()
        start, stop = session_bounds(cfg, Date(2026, 12, 30))
        @test Dates.format(DateTime(start), "HH:MM") == "09:15"
        @test Dates.format(DateTime(stop), "HH:MM") == "15:30"
        @test timezone(start) == IST
    end

    @testset "sheet id env fallback" begin
        withenv("SHEET_ID" => "from-sheet-id", "GOOGLE_SHEET_ID" => "from-google") do
            @test tracker_sheet_id() == "from-sheet-id"
        end
        withenv("SHEET_ID" => "", "GOOGLE_SHEET_ID" => "from-google") do
            @test tracker_sheet_id() == "from-google"
        end
    end
end

include("test_evening.jl")

@testset "Aqua" begin
    Aqua.test_all(NseTracker; ambiguities=false, stale_deps=true)
end

@testset "JET" begin
    JET.test_package(NseTracker; target_modules=(NseTracker,))
end
