"""Time helpers.

Internally every timestamp is a timezone-aware UTC datetime. PST is applied only when
parsing user-facing config values and when formatting output for the client.
"""
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
# The assignment asks for PST, so we use a fixed UTC-8 offset (no daylight-saving shifts).
PST = timezone(timedelta(hours=-8), "PST")


def _is_number(text: str) -> bool:
    try:
        float(text)
        return True
    except ValueError:
        return False


def parse_iso(text: str, default_tz=PST) -> datetime:
    """Parse an ISO-8601 string. Naive strings are assumed to be in `default_tz`."""
    dt = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=default_tz)
    return dt.astimezone(UTC)


def to_utc(value) -> datetime:
    """Normalise whatever the database returns into an aware UTC datetime.

    Handles datetime objects (naive ones are assumed to be UTC), epoch seconds,
    epoch milliseconds and ISO strings.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, (int, float)) or (isinstance(value, str) and _is_number(value)):
        seconds = float(value)
        if seconds > 1e11:  # looks like epoch milliseconds
            seconds /= 1000.0
        return datetime.fromtimestamp(seconds, tz=UTC)
    if isinstance(value, str):
        return parse_iso(value, default_tz=UTC)
    raise TypeError(f"Cannot interpret timestamp: {value!r}")


def to_db(dt: datetime, kind: str):
    """Convert an aware datetime into the representation of the DB timestamp column."""
    if kind == "timestamptz":
        return dt
    if kind == "timestamp_utc":
        return dt.astimezone(UTC).replace(tzinfo=None)
    if kind == "epoch":
        return dt.timestamp()
    raise ValueError(f"Unknown ts_kind '{kind}' (use timestamptz | timestamp_utc | epoch)")


def fmt_pst(dt: datetime) -> str:
    return dt.astimezone(PST).strftime("%Y-%m-%d %I:%M %p PST")
