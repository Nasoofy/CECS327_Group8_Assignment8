import os, sys, unittest
from datetime import datetime, timedelta
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from coverage import make_plan
from datastore import Reading, TimeSeries
from engine import IncompleteDataError, QueryEngine, integrate_kwh, segment_cycles
from protocol import match_query
from registry import Device, Registry
from timeutil import UTC, parse_iso, to_utc
from server import process_request

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
SHARING = NOW - timedelta(days=2)


class FakeSource:
    def __init__(self, name, readings, fail=False):
        self.name, self.readings, self.fail, self.calls = name, readings, fail, []

    def fetch(self, uids, start, end):
        self.calls.append((tuple(uids), start, end))
        if self.fail:
            raise ConnectionError("peer down")
        return sorted((r for r in self.readings if r.uid in uids and start <= r.ts < end), key=lambda r: r.ts)


def series(uid, source, payload, start, end, step_min=10):
    out, t = [], start
    while t < end:
        out.append(Reading(t, uid, dict(payload), source))
        t += timedelta(minutes=step_min)
    return out


CFG = {
    "local_house": "A", "peer_house": "B", "sharing_start_utc": SHARING,
    "sensors": {
        "moisture": {"key_regex": "moisture", "convert": 1.0, "display_unit": "% RH"},
        "water": {"key_regex": "water", "convert": 1.0, "display_unit": "gal"},
        "current": {"key_regex": "ammeter", "convert": 1.0, "display_unit": "A"},
    },
    "water": {"cycle_idle_threshold": 0.0, "max_gap_seconds": 120, "mode": "sum"},
    "electricity": {"voltage": 120.0, "max_gap_seconds": 300, "high_usage_ratio": 1.25,
                    "device_kinds": ["fridge", "dishwasher"]},
}


def make_engine(peer_fail=False, peer_has_history=True, step_min=10):
    reg = Registry([Device("a1", "FridgeA", "fridge", "A", "local"),
                    Device("b1", "FridgeB", "fridge", "B", "peer")])
    hist = NOW - timedelta(days=31)
    p = {"Moisture Meter": "50", "Ammeter": "1.0"}
    q = {"Moisture Meter": "60", "Ammeter": "0.5"}
    local = FakeSource("local-db", series("a1", "local-db", p, hist, NOW, step_min) +
                       series("b1", "local-db", q, SHARING, NOW, step_min))   # replica: post-sharing only
    peer = FakeSource("peer-db", series("b1", "peer-db", q, hist, NOW, step_min) if peer_has_history else [],
                      fail=peer_fail)
    return QueryEngine(CFG, reg, local, peer, now_fn=lambda: NOW), local, peer


class Tests(unittest.TestCase):
    def test_query_matching(self):
        self.assertEqual(match_query("Which house consumed more electricity in the past 24 hours, and by how much?"), "Q3")
        self.assertEqual(match_query("  which HOUSE consumed more electricity in the past 24 hours, and by how much  "), "Q3")
        self.assertEqual(match_query("What is the average moisture inside our kitchen fridges in the past hours, week and month?"), "Q1")
        self.assertIsNone(match_query("What is the weather?"))
        self.assertIsNone(match_query(""))

    def test_plan_local_house_always_local(self):
        p = make_plan(True, NOW - timedelta(days=30), NOW, SHARING)
        self.assertTrue(p.complete_locally)

    def test_plan_after_sharing_is_complete(self):
        p = make_plan(False, SHARING + timedelta(hours=1), NOW, SHARING)
        self.assertTrue(p.complete_locally)

    def test_plan_spanning_sharing_splits(self):
        s = NOW - timedelta(days=7)
        p = make_plan(False, s, NOW, SHARING)
        self.assertEqual(p.remote, (s, SHARING))
        self.assertEqual(p.local, (SHARING, NOW))

    def test_plan_entirely_pre_sharing(self):
        p = make_plan(False, SHARING - timedelta(days=3), SHARING - timedelta(days=1), SHARING)
        self.assertIsNone(p.local)
        self.assertIsNotNone(p.remote)

    def test_merge_dedupes_across_sources(self):
        t = NOW
        a = [Reading(t, "x", {}, "local-db"), Reading(t + timedelta(minutes=1), "x", {}, "local-db")]
        b = [Reading(t, "x", {}, "peer-db")]
        self.assertEqual(len(TimeSeries.merge(a, b)), 2)

    def test_window_bounds(self):
        ts = TimeSeries([Reading(NOW + timedelta(minutes=i), "x", {}, "s") for i in range(10)])
        self.assertEqual(len(ts.window(NOW + timedelta(minutes=2), NOW + timedelta(minutes=5))), 3)

    def test_cycles(self):
        pts = [(NOW + timedelta(seconds=10 * i), v) for i, v in enumerate([0, 0, 5, 5, 0, 3, 0])]
        self.assertEqual(segment_cycles(pts, 0, 120), [10, 3])

    def test_cycle_split_on_gap(self):
        pts = [(NOW, 2), (NOW + timedelta(seconds=10), 2), (NOW + timedelta(seconds=500), 4)]
        self.assertEqual(segment_cycles(pts, 0, 120), [4, 4])

    def test_kwh(self):
        pts = [(NOW + timedelta(minutes=i), 1.0) for i in range(61)]   # 1 A for 60 minutes
        self.assertAlmostEqual(integrate_kwh(pts, 120.0, 300), 0.12, places=6)

    def test_electricity_query_and_house_attribution(self):
        eng, _, _ = make_engine(step_min=1)
        text = eng.q_electricity()
        self.assertIn("House A consumed more", text)          # 1.0 A vs 0.5 A
        self.assertIn("2.878 kWh", text)                      # 1 A * 120 V * (1439 * 60 s) / 3.6e6
        self.assertIn("1.439 kWh", text)                      # house B at 0.5 A

    def test_max_gap_caps_sparse_sampling(self):
        # 10-min samples with max_gap 300 s: each interval counts only 5 min -> documented behaviour
        eng, _, _ = make_engine(step_min=10)
        self.assertIn("1.430 kWh", eng.q_electricity())

    def test_moisture_pulls_pre_sharing_data_from_peer(self):
        eng, local, peer = make_engine()
        eng.q_moisture()
        self.assertTrue(peer.calls, "peer DB must be queried: month window starts before sharing")
        self.assertEqual(peer.calls[0][2], SHARING)           # only the missing pre-sharing part

    def test_short_window_stays_local(self):
        eng, _, peer = make_engine()
        series_, stats = eng._load(eng.reg.of_kind("fridge"), NOW - timedelta(hours=1), NOW)
        self.assertFalse(peer.calls)
        self.assertFalse(stats["peer_db_queried"])

    def test_without_peer_history_replica_only_would_be_partial(self):
        eng, _, _ = make_engine(peer_has_history=False)
        s, stats = eng._load(eng.reg.of_kind("fridge"), NOW - timedelta(days=30), NOW)
        full_b = 30 * 24 * 6
        self.assertLess(len(s["b1"]), full_b)                 # proves replica alone is incomplete

    def test_peer_unreachable_refuses_partial_answer(self):
        eng, _, _ = make_engine(peer_fail=True)
        with self.assertRaises(IncompleteDataError):
            eng.q_moisture()

    def test_process_request_valid_invalid_and_garbage(self):
        eng, _, _ = make_engine(step_min=1)
        ok = process_request(eng, b'{"query": "Which house consumed more electricity in the past 24 hours, and by how much?"}')
        self.assertTrue(ok["ok"])
        bad = process_request(eng, b'{"query": "hello"}')
        self.assertFalse(bad["ok"])
        self.assertIn("cannot be processed", bad["text"])
        self.assertFalse(process_request(eng, b"not json")["ok"])

    def test_timestamp_parsing(self):
        self.assertEqual(parse_iso("2026-11-29T12:00:00-08:00"), datetime(2026, 11, 29, 20, 0, tzinfo=UTC))
        self.assertEqual(to_utc(1_700_000_000), to_utc("1700000000000"))


if __name__ == "__main__":
    unittest.main()
