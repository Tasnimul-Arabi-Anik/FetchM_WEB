"""Shared retry bounds for the two canonical metadata REST clients."""

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


def retry_delay(attempt: int, base: float, status: int | None, retry_after: str | None) -> float | None:
    if status is not None and status not in (408, 429) and not 500 <= status < 600:
        return None
    delay = min(120.0, max(0.0, base) * 2 ** min(attempt - 1, 8))
    if retry_after:
        try:
            seconds = int(retry_after)
        except ValueError:
            try:
                seconds = (parsedate_to_datetime(retry_after) - datetime.now(timezone.utc)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                return delay
        # Do not retry earlier than requested or sleep past the worker's time budget.
        if seconds > 300:
            return None
        delay = max(delay, seconds)
    return delay
