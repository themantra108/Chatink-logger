"""NSE session calendar. Holidays default to Rules & Screens A80:A89."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def now_ist(now: datetime | None = None) -> datetime:
    if now is None:
        return datetime.now(IST)
    if now.tzinfo is None:
        return now.replace(tzinfo=IST)
    return now.astimezone(IST)


def parse_hhmm(value: str) -> time:
    hour, minute = value.split(":")
    return time(int(hour), int(minute))


def is_weekend(day: date) -> bool:
    return day.weekday() >= 5


def is_holiday(day: date, holidays: list[str]) -> bool:
    return day.isoformat() in set(holidays)


def is_trading_day(day: date, holidays: list[str]) -> bool:
    return not is_weekend(day) and not is_holiday(day, holidays)


def session_bounds(cfg: dict, day: date) -> tuple[datetime, datetime]:
    open_t = parse_hhmm(cfg["session"]["open"])
    close_t = parse_hhmm(cfg["session"]["close"])
    start = datetime.combine(day, open_t, tzinfo=IST)
    end = datetime.combine(day, close_t, tzinfo=IST)
    return start, end


def in_trading_hours(cfg: dict, holidays: list[str], now: datetime | None = None) -> bool:
    current = now_ist(now)
    if not is_trading_day(current.date(), holidays):
        return False
    start, end = session_bounds(cfg, current.date())
    return start <= current <= end


def minutes_since_open(cfg: dict, now: datetime | None = None) -> float:
    current = now_ist(now)
    start, _ = session_bounds(cfg, current.date())
    return (current - start).total_seconds() / 60.0


def next_trading_day(day: date, holidays: list[str]) -> date:
    cursor = day + timedelta(days=1)
    while not is_trading_day(cursor, holidays):
        cursor += timedelta(days=1)
    return cursor
