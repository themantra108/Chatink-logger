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

# ---------------------------------------------------------------------------
# Key Annual Market Dates (Substack Ch. 16 + NSE SEBI Sept 2025 expiry rule)
# ---------------------------------------------------------------------------

struct MarketCalendarEvent
    date::Date
    name::String
    scope::String  # "NSE" or "GLOBAL"
    note::String
end

function _nth_weekday_of_month(year::Int, month::Int, target_dow::Int, n::Int)::Date
    d = Date(year, month, 1)
    offset = mod(target_dow - dayofweek(d), 7)
    return d + Day(offset + 7 * (n - 1))
end

function _last_weekday_of_month(year::Int, month::Int, target_dow::Int)::Date
    d = lastdayofmonth(Date(year, month, 1))
    offset = mod(dayofweek(d) - target_dow, 7)
    return d - Day(offset)
end

function _shift_to_prev_trading_day(d::Date, holidays::AbstractVector{Date})::Date
    cursor = d
    while !is_trading_day(cursor, holidays)
        cursor -= Day(1)
    end
    return cursor
end

"""
    annual_market_events(year; holidays = Date[]) -> Vector{MarketCalendarEvent}

Generate key recurring NSE & global market structure dates adapted from Jeff Sun
Substack Chapter 16 ("Key Annual Market Dates to Know"):
- NSE monthly F&O expiry: last Tuesday of every month (SEBI/NSE circular effective Sep 2025)
- Nifty 50 / NSE semi-annual index reconstitution windows (Mar & Sep)
- Quarter-end & year-end institutional fund/ETF rebalancing (Mar, Jun, Sep, Dec)
- US monthly OPEX (3rd Friday) & quarterly triple witching (Mar, Jun, Sep, Dec)
- MSCI semi-annual rebalancing (May & Nov)
- FTSE quarterly rebalancing (Mar, Jun, Sep, Dec)
- Russell 2000 annual reconstitution (4th Friday of June)
"""
function annual_market_events(year::Int; holidays::AbstractVector{Date} = Date[])::Vector{MarketCalendarEvent}
    events = MarketCalendarEvent[]
    for m in 1:12
        nse_exp = _shift_to_prev_trading_day(_last_weekday_of_month(year, m, Tuesday), holidays)
        push!(events, MarketCalendarEvent(nse_exp, "NSE Monthly F&O Expiry", "NSE", "Last Tuesday (holiday-shifted prev trading day) — expect elevated intraday volatility"))
        us_opex = _nth_weekday_of_month(year, m, Friday, 3)
        label = m in (3, 6, 9, 12) ? "US Triple Witching / S&P Rebalance" : "US Monthly OPEX"
        push!(events, MarketCalendarEvent(us_opex, label, "GLOBAL", "3rd Friday — institutional options & futures roll"))
    end
    for m in (3, 6, 9, 12)
        q_end = _shift_to_prev_trading_day(lastdayofmonth(Date(year, m, 1)), holidays)
        note = m == 12 ? "Year-end fund/ETF window dressing & rebalancing" : "Quarter-end fund/ETF rebalancing"
        push!(events, MarketCalendarEvent(q_end, "Quarter-End Rebalancing", "GLOBAL", note))
        ftse_dt = _nth_weekday_of_month(year, m, Friday, 3)
        push!(events, MarketCalendarEvent(ftse_dt, "FTSE Quarterly Rebalance", "GLOBAL", "Closing auction flow watch on index constituents"))
    end
    for m in (3, 9)
        nifty_dt = _shift_to_prev_trading_day(lastdayofmonth(Date(year, m, 1)), holidays)
        push!(events, MarketCalendarEvent(nifty_dt, "Nifty Semi-Annual Reconstitution", "NSE", "Effective close of last trading day of Mar/Sep — check inflows/outflows"))
    end
    for m in (5, 11)
        msci_dt = _shift_to_prev_trading_day(lastdayofmonth(Date(year, m, 1)), holidays)
        push!(events, MarketCalendarEvent(msci_dt, "MSCI Semi-Annual Rebalance", "GLOBAL", "Elevated FII closing-auction flows in Indian weights"))
    end
    russell_dt = _nth_weekday_of_month(year, 6, Friday, 4)
    push!(events, MarketCalendarEvent(russell_dt, "Russell 2000 Annual Reconstitution", "GLOBAL", "4th Friday of June — US small-cap risk sentiment gauge"))
    return sort!(events; by = e -> (e.date, e.scope, e.name))
end

"""Return upcoming `MarketCalendarEvent` items within `within_days` calendar days from `day`."""
function upcoming_market_events(
    day::Date;
    within_days::Int = 30,
    holidays::AbstractVector{Date} = Date[],
)::Vector{MarketCalendarEvent}
    horizon = day + Day(within_days)
    years = unique([Dates.year(day), Dates.year(horizon)])
    all_ev = MarketCalendarEvent[]
    for y in years
        append!(all_ev, annual_market_events(y; holidays = holidays))
    end
    return [e for e in all_ev if day <= e.date <= horizon]
end

