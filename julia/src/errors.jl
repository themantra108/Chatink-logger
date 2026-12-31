"""
Typed exception hierarchy for `JeffSunNSE.jl` v4.1.2.
Replaces generic `error(...)` calls so callers, CI checks, and tests can dispatch
or catch domain-specific failures cleanly.
"""

abstract type JeffSunError <: Exception end

struct SheetsAPIError <: JeffSunError
    endpoint::String
    status::Int
    body::String
end

function Base.showerror(io::IO, e::SheetsAPIError)
    print(io, "SheetsAPIError(", e.endpoint, ", HTTP ", e.status, "): ", first(e.body, 500))
end

struct CoverageError <: JeffSunError
    valid_n::Int
    universe_n::Int
    min_coverage::Int
    message::String
end

function Base.showerror(io::IO, e::CoverageError)
    print(io, "CoverageError(", e.valid_n, "/", e.universe_n, " < min ", e.min_coverage, "): ", e.message)
end

struct YahooFetchError <: JeffSunError
    symbol::String
    message::String
end

function Base.showerror(io::IO, e::YahooFetchError)
    print(io, "YahooFetchError(", e.symbol, "): ", e.message)
end

struct BhavcopyNotFoundError <: JeffSunError
    exchange::String
    start_date::Date
    lookback_days::Int
end

function Base.showerror(io::IO, e::BhavcopyNotFoundError)
    print(io, "BhavcopyNotFoundError(", e.exchange, "): no valid file within ", e.lookback_days, " days of ", e.start_date)
end
