"""NSE session calendar. Holidays default to `TrackerConfig.holidays`."""

const IST = TimeZone("Asia/Kolkata")

function now_ist(now::Union{ZonedDateTime,DateTime,Nothing}=nothing)::ZonedDateTime
    if now === nothing
        return astimezone(ZonedDateTime(now_utc(), IST), IST)
    elseif now isa ZonedDateTime
        return astimezone(now, IST)
    else
        return ZonedDateTime(now, IST)
    end
end

now_utc() = Dates.now(UTC)

is_weekend(day::Date) = dayofweek(day) >= 6

function is_holiday(day::Date, holidays::Vector{Date})::Bool
    return day in holidays
end

function is_trading_day(day::Date, holidays::Vector{Date})::Bool
    return !is_weekend(day) && !is_holiday(day, holidays)
end

function session_bounds(cfg::TrackerConfig, day::Date)::Tuple{ZonedDateTime,ZonedDateTime}
    start = ZonedDateTime(DateTime(day, cfg.session.open), IST)
    stop = ZonedDateTime(DateTime(day, cfg.session.close), IST)
    return start, stop
end

function in_trading_hours(
    cfg::TrackerConfig,
    holidays::Vector{Date},
    now::Union{ZonedDateTime,DateTime,Nothing}=nothing,
)::Bool
    current = now_ist(now)
    day = Date(current)
    is_trading_day(day, holidays) || return false
    start, stop = session_bounds(cfg, day)
    return start <= current <= stop
end

function minutes_since_open(
    cfg::TrackerConfig, now::Union{ZonedDateTime,DateTime,Nothing}=nothing
)::Float64
    current = now_ist(now)
    start, _ = session_bounds(cfg, Date(current))
    return (datetime2unix(DateTime(current)) - datetime2unix(DateTime(start))) / 60
end

function next_trading_day(day::Date, holidays::Vector{Date})::Date
    cursor = day + Day(1)
    while !is_trading_day(cursor, holidays)
        cursor += Day(1)
    end
    return cursor
end

function format_run_ist(now::Union{ZonedDateTime,Nothing}=nothing)::String
    current = now_ist(now)
    return Dates.format(DateTime(current), "yyyy-mm-dd HH:MM") * " IST"
end
