"""Wait for an IST clock time so a slightly early GitHub cron still acts on time."""

from __future__ import annotations

import time
from datetime import datetime

from .calendar import now_ist


def wait_until_ist(hhmmss: str, max_wait_seconds: int = 360, now: datetime | None = None, sleeper=time.sleep) -> datetime:
    current = now_ist(now)
    hour, minute, second = [int(part) for part in hhmmss.split(":")]
    target = current.replace(hour=hour, minute=minute, second=second, microsecond=0)
    delay = (target - current).total_seconds()
    if 0 < delay <= max_wait_seconds:
        sleeper(delay)
        return now_ist()
    return current


def hhmm(now: datetime | None = None) -> int:
    current = now_ist(now)
    return current.hour * 100 + current.minute
