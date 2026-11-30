"""Query-completeness logic for forward-only replication.

Facts we rely on:
  * The local DB holds ALL history of the local house's devices.
  * The local DB holds the peer house's devices ONLY from `sharing_start` onward.
  * The peer's original DB holds the peer house's full history.

So for a requested window [start, end) and a *peer-owned* device:
  start >= sharing_start          -> local replica is complete
  end   <= sharing_start          -> everything is pre-sharing, fetch from peer DB
  otherwise                       -> split at sharing_start:
                                       [start, sharing_start) from peer DB
                                       [sharing_start, end)   from local replica
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional, Tuple

from timeutil import fmt_pst

Range = Tuple[datetime, datetime]


@dataclass(frozen=True)
class Plan:
    local: Optional[Range]    # range to read from the LOCAL database
    remote: Optional[Range]   # range that must be fetched from the PEER database
    note: str                 # human-readable explanation (shown to the user)

    @property
    def complete_locally(self) -> bool:
        return self.remote is None


def make_plan(is_local_house: bool, start: datetime, end: datetime, sharing_start: datetime) -> Plan:
    if is_local_house:
        return Plan((start, end), None, "own devices: local DB holds the full history")

    shared_at = fmt_pst(sharing_start)
    if start >= sharing_start:
        return Plan((start, end), None,
                    f"complete from local replica (window starts after sharing began at {shared_at})")
    if end <= sharing_start:
        return Plan(None, (start, end),
                    f"window is entirely before sharing began ({shared_at}): fetched from peer's original DB")
    return Plan((sharing_start, end), (start, sharing_start),
                f"window spans sharing start ({shared_at}): pre-sharing part fetched from peer's "
                f"original DB, rest read from local replica")
