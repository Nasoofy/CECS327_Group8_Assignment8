"""Distributed query engine for the two-house IoT system.

For each query it:
  1. picks the relevant devices from the metadata registry (by kind),
  2. builds a coverage plan per house (what the local DB can answer vs. what must be
     fetched from the teammate's original DB),
  3. loads + merges the readings into per-device TimeSeries,
  4. computes the result, keeping the house label on every value,
  5. formats the answer in PST and imperial units.
"""
from __future__ import annotations

import logging
import re
from collections import defaultdict
from datetime import datetime, timedelta
from statistics import fmean

from coverage import make_plan
from datastore import TimeSeries
from timeutil import UTC, fmt_pst

log = logging.getLogger(__name__)

WINDOWS = [
    ("past hour", timedelta(hours=1)),
    ("past week", timedelta(days=7)),
    ("past month", timedelta(days=30)),
]


class IncompleteDataError(RuntimeError):
    """Raised when a complete answer cannot be produced (e.g. peer DB unreachable)."""


# ---------------------------------------------------------------------------------
# Pure calculation helpers (unit-tested separately)
# ---------------------------------------------------------------------------------
def segment_cycles(points, idle_threshold, max_gap_s, mode="sum"):
    """Split [(ts, value)] into dishwasher cycles and return one water total per cycle.

    A cycle is a maximal run of consecutive readings with value > idle_threshold.
    A cycle also ends if two active readings are more than `max_gap_s` seconds apart.
    mode "sum": each reading is the water used since the previous reading -> cycle = sum.
    mode "max": each reading is a running total that resets per cycle     -> cycle = max.
    """
    def close(run):
        return sum(run) if mode == "sum" else max(run)

    cycles, run, last_active = [], [], None
    for ts, v in points:
        if v > idle_threshold:
            if run and (ts - last_active).total_seconds() > max_gap_s:
                cycles.append(close(run))
                run = []
            run.append(v)
            last_active = ts
        elif run:
            cycles.append(close(run))
            run = []
    if run:
        cycles.append(close(run))
    return cycles


def integrate_kwh(points, volts, max_gap_s):
    """Energy in kWh from [(ts, amps)] using left-hold integration of P = I * V.

    Each sample is held until the next one, capped at `max_gap_s` so an outage in the data
    is not counted as consumption. The final sample has no successor and adds nothing.
    """
    watt_seconds = 0.0
    for (t0, amps), (t1, _) in zip(points, points[1:]):
        watt_seconds += amps * volts * min((t1 - t0).total_seconds(), max_gap_s)
    return watt_seconds / 3_600_000.0


# ---------------------------------------------------------------------------------
class QueryEngine:
    def __init__(self, cfg, registry, local, peer, now_fn=None):
        self.cfg = cfg
        self.reg = registry
        self.local = local
        self.peer = peer
        self.sharing = cfg["sharing_start_utc"]
        self.local_house = cfg["local_house"]
        self.peer_house = cfg["peer_house"]
        self.now_fn = now_fn or (lambda: datetime.now(UTC))
        self._rx = {name: re.compile(s["key_regex"], re.I) for name, s in cfg["sensors"].items()}

    def run(self, qid: str) -> str:
        return {"Q1": self.q_moisture, "Q2": self.q_water, "Q3": self.q_electricity}[qid]()

    # ------------------------------------------------------------------ loading
    def _require(self, *kinds):
        devices = self.reg.of_kinds(kinds)
        if not devices:
            raise LookupError(
                f"No devices of kind {kinds} found in the DataNiz metadata. "
                "Check 'device_kinds' in config.json.")
        return devices

    def _load(self, devices, start, end):
        """Fetch + merge data for `devices` over [start, end) from the right databases."""
        own = [d.uid for d in devices if d.house == self.local_house]
        shared = [d.uid for d in devices if d.house != self.local_house]
        streams = defaultdict(list)
        stats = {"own_rows": 0, "replica_rows": 0, "peer_db_rows": 0, "peer_db_queried": False}

        def add(rows, key):
            by_uid = defaultdict(list)
            for r in rows:
                by_uid[r.uid].append(r)
            for uid, lst in by_uid.items():
                streams[uid].append(lst)
            stats[key] += len(rows)

        if own:
            plan = make_plan(True, start, end, self.sharing)
            add(self.local.fetch(own, *plan.local), "own_rows")
        if shared:
            plan = make_plan(False, start, end, self.sharing)
            if plan.local:
                add(self.local.fetch(shared, *plan.local), "replica_rows")
            if plan.remote:
                stats["peer_db_queried"] = True
                try:
                    rows = self.peer.fetch(shared, *plan.remote)
                except Exception as exc:  # noqa: BLE001
                    raise IncompleteDataError(
                        "The requested window includes pre-sharing data that only the teammate's "
                        f"original database has, and it could not be reached ({exc}). "
                        "Refusing to return a partial answer.") from exc
                add(rows, "peer_db_rows")

        series = {d.uid: TimeSeries.merge(*streams.get(d.uid, [])) for d in devices}
        return series, stats

    def _values(self, readings, sensor):
        """[(ts, converted_value)] for the sensor whose payload key matches config regex."""
        rx = self._rx[sensor]
        factor = self.cfg["sensors"][sensor].get("convert", 1.0)
        out = []
        for r in readings:
            for key, raw in r.payload.items():
                if not rx.search(str(key)):
                    continue
                try:
                    val = float(raw)
                except (TypeError, ValueError):
                    continue
                out.append((r.ts, val * factor))
                break
        return out

    # --------------------------------------------------------------- formatting
    def _label(self, house):
        return f"House {house} ({'local' if house == self.local_house else 'peer'})"

    def _avg_text(self, per_house, unit):
        every = [v for vs in per_house.values() for v in vs]
        if not every:
            return "no data in this window"
        parts = ", ".join(f"House {h}: {fmean(vs):.2f} (n={len(vs)})"
                          for h, vs in sorted(per_house.items()) if vs)
        return f"{fmean(every):.2f} {unit}   [{parts}]"

    def _provenance(self, devices, stats, spans):
        lines = ["", f"House ownership & metadata used ({len(devices)} devices):", self.reg.table(devices),
                 "", "Distributed query plan:"]
        for label, start, end in spans:
            note = make_plan(False, start, end, self.sharing).note
            lines.append(f"  - {label} ({fmt_pst(start)} -> {fmt_pst(end)}), House {self.peer_house}: {note}")
        lines.append(
            f"  - Rows used: own devices from local DB = {stats['own_rows']}; "
            f"peer devices from local replica = {stats['replica_rows']}; "
            f"peer devices fetched from peer DB = {stats['peer_db_rows']} "
            f"(peer DB queried: {'yes' if stats['peer_db_queried'] else 'no'})")
        return lines

    # ---------------------------------------------------------------- queries
    def q_moisture(self):
        now = self.now_fn()
        devices = self._require("fridge")
        series, stats = self._load(devices, now - WINDOWS[-1][1], now)
        unit = self.cfg["sensors"]["moisture"]["display_unit"]

        lines = [f"Average moisture inside kitchen fridges ({unit}) - as of {fmt_pst(now)}:"]
        spans = []
        for label, delta in WINDOWS:
            start = now - delta
            per_house = defaultdict(list)
            for d in devices:
                per_house[d.house] += [v for _, v in self._values(series[d.uid].window(start, now), "moisture")]
            lines.append(f"  {label:<10} {self._avg_text(per_house, unit)}")
            spans.append((label, start, now))
        return "\n".join(lines + self._provenance(devices, stats, spans))

    def q_water(self):
        now = self.now_fn()
        devices = self._require("dishwasher")
        series, stats = self._load(devices, now - WINDOWS[-1][1], now)
        unit = self.cfg["sensors"]["water"]["display_unit"]
        w = self.cfg["water"]

        lines = [f"Average water consumption per dishwasher cycle ({unit}/cycle) - as of {fmt_pst(now)}:"]
        spans = []
        for label, delta in WINDOWS:
            start = now - delta
            per_house = defaultdict(list)
            for d in devices:
                pts = self._values(series[d.uid].window(start, now), "water")
                per_house[d.house] += segment_cycles(
                    pts, w["cycle_idle_threshold"], w["max_gap_seconds"], w.get("mode", "sum"))
            lines.append(f"  {label:<10} {self._avg_text(per_house, unit)}   (n = cycles)")
            spans.append((label, start, now))
        return "\n".join(lines + self._provenance(devices, stats, spans))

    def q_electricity(self):
        now = self.now_fn()
        start = now - timedelta(hours=24)
        e = self.cfg["electricity"]
        devices = self._require(*e["device_kinds"])
        series, stats = self._load(devices, start, now)

        per_device, totals = [], defaultdict(float)
        for d in devices:
            pts = self._values(series[d.uid].window(start, now), "current")
            kwh = integrate_kwh(pts, e["voltage"], e["max_gap_seconds"])
            per_device.append((d, kwh, len(pts)))
            totals[d.house] += kwh

        a, b = self.local_house, self.peer_house
        ta, tb = totals[a], totals[b]
        lines = [f"Electricity consumed in the past 24 hours ({fmt_pst(start)} -> {fmt_pst(now)}):",
                 f"  {self._label(a)}: {ta:.3f} kWh",
                 f"  {self._label(b)}: {tb:.3f} kWh", ""]

        if abs(ta - tb) < 1e-9:
            lines.append("Result: both houses consumed the same amount of electricity.")
        else:
            hi, lo = (a, b) if ta > tb else (b, a)
            hi_kwh, lo_kwh = max(ta, tb), min(ta, tb)
            pct = f"{(hi_kwh / lo_kwh - 1) * 100:.1f}% more" if lo_kwh > 0 else "n/a (other house used 0)"
            lines.append(f"Result: House {hi} consumed more - by {hi_kwh - lo_kwh:.3f} kWh ({pct} than House {lo}).")
            ratio = hi_kwh / lo_kwh if lo_kwh > 0 else float("inf")
            top = max((x for x in per_device if x[0].house == hi), key=lambda x: x[1], default=None)
            if ratio >= e["high_usage_ratio"] and top:
                share = top[1] / hi_kwh * 100 if hi_kwh else 0
                lines.append(f"Usage flag: House {hi} used {ratio:.2f}x the other house (threshold "
                             f"{e['high_usage_ratio']}x) -> unusually high. Largest contributor: "
                             f"{top[0].name} ({top[1]:.3f} kWh, {share:.0f}% of the house).")
            else:
                lines.append(f"Usage flag: ratio {ratio:.2f}x is below the {e['high_usage_ratio']}x threshold "
                             "-> no unusually high consumption.")

        lines += ["", "Per-device breakdown (kWh = amps x volts x hours / 1000, "
                      f"{e['voltage']:.0f} V, assumed power factor 1):"]
        for d, kwh, n in sorted(per_device, key=lambda x: (x[0].house, x[0].name)):
            lines.append(f"  House {d.house} | {d.name} ({d.kind}) | {kwh:.3f} kWh | {n} readings")
        return "\n".join(lines + self._provenance(devices, stats, [("past 24 hours", start, now)]))
