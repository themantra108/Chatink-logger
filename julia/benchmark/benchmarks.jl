using BenchmarkTools
using Dates
using NseTracker

const CFG = load_config()

const SUITE = BenchmarkGroup()
SUITE["config"] = @benchmarkable load_config()
SUITE["calendar"] = @benchmarkable session_bounds($CFG, Date(2026, 12, 30))
