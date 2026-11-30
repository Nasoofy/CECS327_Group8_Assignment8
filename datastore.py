"""In-memory data structure used to combine readings from several sources.

Why a sorted array + bisect (instead of a linked list or BST)?
  * IoT readings arrive in time order and are read-heavy once loaded, so we never need
    random inserts. A sorted array gives O(log n) window lookups via `bisect`.
  * Each database returns rows already ordered by time, so combining the local replica
    and the peer's original database is a streaming k-way merge (`heapq.merge`), O(n).
  * Duplicates that appear in both databases around the sharing boundary are dropped
    during the merge.
"""
from __future__ import annotations

import heapq
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class Reading:
    ts: datetime      # aware UTC
    uid: str          # DataNiz asset uid of the device that produced it
    payload: dict     # raw sensor payload
    source: str       # which database it came from ("local-db" / "peer-db")


class TimeSeries:
    """Time-ordered readings for ONE device."""

    def __init__(self, readings):
        self._rows = list(readings)
        self._ts = [r.ts for r in self._rows]

    @classmethod
    def merge(cls, *streams):
        """Merge already-sorted streams, dropping cross-source duplicates (same ts)."""
        merged: list[Reading] = []
        for r in heapq.merge(*streams, key=lambda r: r.ts):
            if merged and merged[-1].ts == r.ts and merged[-1].source != r.source:
                continue
            merged.append(r)
        return cls(merged)

    def window(self, start: datetime, end: datetime):
        """Readings with start <= ts < end."""
        return self._rows[bisect_left(self._ts, start):bisect_left(self._ts, end)]

    def __len__(self):
        return len(self._rows)
