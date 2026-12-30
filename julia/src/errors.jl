"""Custom exception types for the NSE tracker."""

struct ConfigError <: Exception
    msg::String
end

struct CalendarError <: Exception
    msg::String
end

struct DataError <: Exception
    msg::String
end

struct FetchError <: Exception
    symbol::String
    msg::String
end

struct SheetError <: Exception
    msg::String
end

struct CoverageError <: Exception
    valid::Int
    universe::Int
end

Base.showerror(io::IO, e::ConfigError) = print(io, "ConfigError: ", e.msg)
Base.showerror(io::IO, e::CalendarError) = print(io, "CalendarError: ", e.msg)
Base.showerror(io::IO, e::DataError) = print(io, "DataError: ", e.msg)
function Base.showerror(io::IO, e::FetchError)
    return print(io, "FetchError: ", e.symbol, ": ", e.msg)
end
Base.showerror(io::IO, e::SheetError) = print(io, "SheetError: ", e.msg)
function Base.showerror(io::IO, e::CoverageError)
    return print(
        io, "Only ", e.valid, "/", e.universe, " stocks fetched; not overwriting the sheet."
    )
end
