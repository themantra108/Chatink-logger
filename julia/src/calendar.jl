"""
NSE session calendar in Indian Standard Time (fixed UTC+05:30, no DST).
Implements JS-SESSION-01 (09:15-15:30 IST) and JS-HOLIDAY-01 (weekends + NSE holidays).
"""

const IST_OFFSET = Hour(5) + Minute(30)

"""Return the current UTC instant shifted into IST (UTC+05:30)."""
now_ist()::DateTime = now(UTC) + IST_OFFSET

"""Convert a UTC `DateTime` to IST (UTC+05:30)."""
utc_to_ist(dt_utc::DateTime)::DateTime = dt_utc + IST_OFFSET

"""Convert a Unix epoch timestamp (seconds) to an IST `DateTime`."""
unix_to_ist(epoch_sec::Real)::DateTime = unix2datetime(Float64(epoch_sec)) + IST_OFFSET

function parse_hhmm(value::AbstractString)::Time
    parts = split(strip(value), ':')
    return Time(parse(Int, parts[1]), parse(Int, parts[2]))
end

is_weekend(day::Date)::Bool = dayofweek(day) >= 6

function is_holiday(day::Date, holidays::AbstractVector{Date})::Bool
    return day in holidays
end

function is_trading_day(day::Date, holidays::AbstractVector{Date})::Bool
    return !is_weekend(day) && !is_holiday(day, holidays)
end

function session_bounds(cfg::TrackerConfig, day::Date)::Tuple{DateTime, DateTime}
    open_t = parse_hhmm(cfg.session.open)
    close_t = parse_hhmm(cfg.session.close)
    return (DateTime(day, open_t), DateTime(day, close_t))
end

function in_trading_hours(cfg::TrackerConfig, holidays::AbstractVector{Date}, current_ist::DateTime = now_ist())::Bool
    day = Date(current_ist)
    is_trading_day(day, holidays) || return false
    start_dt, end_dt = session_bounds(cfg, day)
    return start_dt <= current_ist <= end_dt
end

function minutes_since_open(cfg::TrackerConfig, current_ist::DateTime = now_ist())::Float64
    start_dt, _ = session_bounds(cfg, Date(current_ist))
    return Millisecond(current_ist - start_dt).value / 60_000.0
end

function next_trading_day(day::Date, holidays::AbstractVector{Date})::Date
    cursor = day + Day(1)
    while !is_trading_day(cursor, holidays)
        cursor += Day(1)
    end
    return cursor
end

function prev_trading_day(day::Date, holidays::AbstractVector{Date})::Date
    cursor = day - Day(1)
    while !is_trading_day(cursor, holidays)
        cursor -= Day(1)
    end
    return cursor
end

function trading_days_between(start_day::Date, end_day::Date, holidays::AbstractVector{Date})::Int
    end_day < start_day && return 0
    count = 0
    cursor = start_day
    while cursor <= end_day
        is_trading_day(cursor, holidays) && (count += 1)
        cursor += Day(1)
    end
    return count
end

function trading_days_held(entry_day::Date, today::Date, holidays::AbstractVector{Date})::Int
    today < entry_day && return 0
    return max(0, trading_days_between(entry_day, today, holidays) - 1)
end

format_ist(dt::DateTime)::String = Dates.format(dt, dateformat"yyyy-mm-dd HH:MM") * " IST"
