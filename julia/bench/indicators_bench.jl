# Lightweight standalone Chairmarks.jl benchmark verifying zero-allocation indicator kernels.
# Run with:
#   julia --project=julia/bench -e 'using Pkg; Pkg.develop(path="julia"); Pkg.instantiate()'
#   julia --project=julia/bench julia/bench/indicators_bench.jl

using Chairmarks
using Dates
using JeffSunNSE

function main()
    n = 500
    closes = [100.0 + 0.1 * i + sin(i * 0.2) for i in 1:n]
    dates = [Date(2025, 1, 1) + Day(i) for i in 1:n]
    s = OHLCVSeries(dates, closes .- 0.2, closes .+ 1.5, closes .- 1.5, closes, fill(500_000.0, n))

    b_sma = @be sma_last($closes, 50)
    b_ema = @be ema_last($closes, 20)
    b_view = @be view_series($s, 100, 400)
    println("sma_last(50): ", minimum(b_sma))
    println("ema_last(20): ", minimum(b_ema))
    println("view_series:  ", minimum(b_view))

    # Assert strict zero heap allocation on hot indicator kernels
    sma_allocs = @allocated sma_last(closes, 50)
    ema_allocs = @allocated ema_last(closes, 20)
    view_allocs = @allocated view_series(s, 100, 400)
    println("Alloc bytes -> sma_last=$(sma_allocs), ema_last=$(ema_allocs), view_series=$(view_allocs)")
    @assert sma_allocs == 0 "sma_last allocated $(sma_allocs) bytes!"
    @assert ema_allocs == 0 "ema_last allocated $(ema_allocs) bytes!"
    @assert view_allocs == 0 "view_series allocated $(view_allocs) bytes!"
    println("BENCH_OK: All hot kernels are strictly 0-allocation.")
end

main()
