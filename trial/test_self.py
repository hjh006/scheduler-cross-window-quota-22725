#!/usr/bin/env python3
"""Comprehensive self-test suite + brute-force oracle fuzz tests for Order #22725."""
from __future__ import annotations

import copy
import json
import random
import subprocess
import sys
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

STARTER_DIR = Path(__file__).resolve().parent / "starter"
if str(STARTER_DIR) not in sys.path:
    sys.path.insert(0, str(STARTER_DIR))

import engine


def assert_no_floats(tc: unittest.TestCase, obj: Any, path: str = "root") -> None:
    """Recursively verify that no float appears anywhere in the output payload."""
    if isinstance(obj, float):
        tc.fail(f"Found float {obj!r} at {path}")
    elif isinstance(obj, dict):
        for k, v in obj.items():
            assert_no_floats(tc, v, f"{path}.{k}")
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            assert_no_floats(tc, v, f"{path}[{i}]")


def assert_conservation_invariants(tc: unittest.TestCase, out: Dict[str, Any]) -> None:
    """Check all conservation invariants and exact-integer guarantees on engine output."""
    assert_no_floats(tc, out)
    tc.assertEqual(out["status"], "ok")
    tasks_by_group: Dict[str, List[Dict[str, Any]]] = {gid: [] for gid in out["groups"]}
    for tid, t in out["tasks"].items():
        tc.assertEqual(t["task_id"], tid)
        gid = t["group_id"]
        tc.assertIn(gid, tasks_by_group)
        tasks_by_group[gid].append(t)

        seg_sum = sum((e - s) * u for s, e, u in t["segments"])
        tc.assertEqual(t["committed_units"], seg_sum, f"task {tid} committed != sum(segments)")
        tc.assertEqual(
            t["total_usage_units"],
            t["committed_units"] + t["inflight_units"],
            f"task {tid} total != committed + inflight",
        )
        tc.assertEqual(
            sum(t["per_window_usage"].values()),
            t["total_usage_units"],
            f"task {tid} sum(per_window_usage) != total_usage_units",
        )
        for wk, wv in t["per_window_usage"].items():
            tc.assertGreater(wv, 0, f"task {tid} zero/neg entry in per_window_usage[{wk}]")

    for gid, g in out["groups"].items():
        gtasks = tasks_by_group[gid]
        expected_comm = sum(t["committed_units"] for t in gtasks)
        expected_inf = sum(t["inflight_units"] for t in gtasks)
        tc.assertEqual(g["total_committed_units"], expected_comm, f"group {gid} committed mismatch")
        tc.assertEqual(g["total_inflight_units"], expected_inf, f"group {gid} inflight mismatch")
        tc.assertEqual(
            g["total_used_units"],
            g["total_committed_units"] + g["total_inflight_units"],
            f"group {gid} total != comm + inf",
        )

        # Verify per-window conservation across all tasks in group.
        expected_per_w: Dict[str, int] = {}
        for t in gtasks:
            for wk, wv in t["per_window_usage"].items():
                expected_per_w[wk] = expected_per_w.get(wk, 0) + wv

        for wk, wsnap in g["windows"].items():
            tc.assertEqual(wsnap["window_index"], int(wk))
            tc.assertEqual(wsnap["window_end"] - wsnap["window_start"], g["window_sec"])
            tc.assertEqual(wsnap["effective_limit"], wsnap["limit_units"] + wsnap["carryover_in"])
            tc.assertEqual(wsnap["total_used_units"], wsnap["committed_units"] + wsnap["inflight_units"])
            tc.assertEqual(wsnap["remaining_units"], max(0, wsnap["effective_limit"] - wsnap["total_used_units"]))
            tc.assertEqual(wsnap["overrun_units"], max(0, wsnap["total_used_units"] - wsnap["effective_limit"]))
            tc.assertEqual(wsnap["exhausted"], wsnap["total_used_units"] >= wsnap["effective_limit"])
            tc.assertEqual(wsnap["total_used_units"], expected_per_w.get(wk, 0), f"group {gid} window {wk} mismatch")
            if g["exhaustion_policy"] == "auto_preempt":
                tc.assertEqual(wsnap["overrun_units"], 0, f"auto_preempt group {gid} window {wk} had overrun")

        for wk, wv in expected_per_w.items():
            if wv > 0:
                tc.assertIn(wk, g["windows"], f"group {gid} missing non-zero window {wk}")


def replay_verify_earliest(
    tc: unittest.TestCase,
    base_payload: Dict[str, Any],
    rejected_event: Dict[str, Any],
    earliest: Optional[int],
    search_horizon: int = 80,
) -> None:
    """Brute-force oracle verifying earliest_schedulable_ts by literally replaying rejected_event at every integer t."""
    ev_type = engine.EVENT_ALIASES.get(rejected_event["type"], rejected_event["type"])

    def _try_at(t: int) -> bool:
        p = copy.deepcopy(base_payload)
        ev = copy.deepcopy(rejected_event)
        ev["event_id"] = f"probe_{t}"
        if ev_type == "schedule":
            dur = ev["end"] - ev["start"]
            ev["start"] = t
            ev["end"] = t + dur
            if "ts" in ev:
                ev["ts"] = max(ev["ts"], t)
        else:
            ev["ts"] = t
        p["events"].append(ev)
        res = engine.run(p)
        return res["event_results"][-1]["status"] == "accepted"

    orig_start = rejected_event["start"] if ev_type == "schedule" else rejected_event["ts"]
    if earliest is None:
        for t in range(orig_start, orig_start + search_horizon):
            tc.assertFalse(
                _try_at(t),
                f"Engine returned earliest=None, but replay at t={t} was ACCEPTED! event={rejected_event}",
            )
    else:
        tc.assertGreaterEqual(earliest, orig_start)
        tc.assertTrue(
            _try_at(earliest),
            f"Replay at earliest={earliest} was REJECTED! event={rejected_event}",
        )
        # Check every single integer t in [orig_start, earliest) is REJECTED!
        for t in range(orig_start, earliest):
            tc.assertFalse(
                _try_at(t),
                f"Replay at t={t} < earliest={earliest} was ACCEPTED! event={rejected_event}",
            )


class TestCrossWindowQuotaEngine(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1. Canonical Bid #110410 acceptance example & window-end cancel
    # ------------------------------------------------------------------
    def test_canonical_bid_110410_exact_splitting_and_rejection(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j3", "start": 12, "end": 14, "units": 1},
                {"event_id": "e4", "type": "query_window", "group_id": "g1", "ts": 14, "window_index": 0},
                {"event_id": "e5", "type": "query_window", "group_id": "g1", "ts": 14, "window_index": 1},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)

        r1, r2, r3 = out["event_results"][:3]
        self.assertEqual(r1["status"], "accepted")
        self.assertEqual(r1["earliest_schedulable_ts"], 8)

        self.assertEqual(r2["status"], "rejected")
        self.assertEqual(r2["reason"], "window_quota_exceeded")
        self.assertEqual(r2["blocking_window"], 1)
        self.assertEqual(r2["earliest_schedulable_ts"], 18)
        self.assertNotIn("j2", out["tasks"])

        self.assertEqual(r3["status"], "accepted")
        self.assertEqual(r3["earliest_schedulable_ts"], 12)

        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 2, "1": 2})
        self.assertEqual(out["tasks"]["j3"]["per_window_usage"], {"1": 2})

        q0, q1 = out["queries"]
        self.assertEqual(q0["committed_units"], 2)
        self.assertEqual(q0["remaining_units"], 2)
        self.assertFalse(q0["exhausted"])
        self.assertEqual(q1["committed_units"], 4)
        self.assertEqual(q1["remaining_units"], 0)
        self.assertTrue(q1["exhausted"])

        # Verify replaying [18, 21) right after e1 IS accepted.
        replay_verify_earliest(
            self,
            {"groups": payload["groups"], "events": [payload["events"][0]]},
            payload["events"][1],
            18,
        )

    def test_canonical_bid_110410_window_end_cancellation(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "cancel", "task_id": "j1", "ts": 10},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 12, "end": 15, "units": 1},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][1]["status"], "accepted")
        self.assertEqual(out["event_results"][2]["status"], "accepted")
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 2})
        self.assertEqual(out["tasks"]["j1"]["segments"], [[8, 10, 1]])
        self.assertEqual(out["tasks"]["j2"]["per_window_usage"], {"1": 3})
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["committed_units"], 2)
        self.assertEqual(out["groups"]["g1"]["windows"]["1"]["committed_units"], 3)

    def test_cancel_before_start_and_after_end(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 20, "end": 25, "units": 2, "ts": 5},
                {"event_id": "e2", "type": "cancel", "task_id": "j1", "ts": 10},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 10, "end": 15, "units": 2},
                {"event_id": "e4", "type": "cancel", "task_id": "j2", "ts": 15},
                {"event_id": "e5", "type": "cancel", "task_id": "j2", "ts": 16},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][1]["status"], "accepted")
        self.assertEqual(out["tasks"]["j1"]["total_usage_units"], 0)
        self.assertEqual(out["tasks"]["j1"]["segments"], [])
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {})
        self.assertEqual(out["event_results"][3]["status"], "rejected")
        self.assertEqual(out["event_results"][3]["reason"], "already_terminal")
        self.assertEqual(out["event_results"][4]["status"], "rejected")
        self.assertEqual(out["event_results"][4]["reason"], "already_terminal")

    # ------------------------------------------------------------------
    # 2. Multi-window spanning, negative/non-zero epoch_offset, large ts
    # ------------------------------------------------------------------
    def test_non_zero_and_negative_epoch_offset_multi_window_split(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 10, "epoch_offset": 7, "limit_units": 30},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 5, "end": 29, "units": 2},
            ],
        }
        # Windows: -1: [-3, 7), 0: [7, 17), 1: [17, 27), 2: [27, 37)
        # Overlaps: -1 -> 2*2=4, 0 -> 10*2=20, 1 -> 10*2=20, 2 -> 2*2=4
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"-1": 4, "0": 20, "1": 20, "2": 4})
        self.assertEqual(out["tasks"]["j1"]["total_usage_units"], 48)
        self.assertEqual(out["groups"]["g1"]["windows"]["-1"]["window_start"], -3)
        self.assertEqual(out["groups"]["g1"]["windows"]["-1"]["window_end"], 7)

    def test_large_unix_timestamps_and_huge_window_performance(self) -> None:
        base_ts = 19676 * 86400  # exact start of day window
        payload = {
            "groups": {
                "g1": {"window_sec": 86400, "epoch_offset": 0, "limit_units": 50000, "carryover_cap": 10000},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": base_ts, "end": base_ts + 40000, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": base_ts + 10, "end": base_ts + 30010, "units": 1},
                {"event_id": "e3", "type": "query_window", "group_id": "g1", "ts": base_ts + 100000, "window_index": 19677},
            ],
        }
        t0 = time.perf_counter()
        out = engine.run(payload)
        elapsed = time.perf_counter() - t0
        self.assertLess(elapsed, 0.2)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][0]["status"], "accepted")
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["blocking_window"], 19676)
        # Window 19676 has eff=60000 (carryover_cap=10000 from empty prior windows), used=40000 -> rem=20000.
        # Duration 30000 can place 20000 in W19676 and 10000 in W19677 -> earliest = base_ts + 86400 - 20000!
        self.assertEqual(out["event_results"][1]["earliest_schedulable_ts"], base_ts + 86400 - 20000)

    # ------------------------------------------------------------------
    # 3. Cross-window in-flight accounting & streaming admission
    # ------------------------------------------------------------------
    def test_cross_window_inflight_blocks_second_window_streaming_admission(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10, "exhaustion_policy": "report"},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 8, "units": 2},
                {"event_id": "e2", "type": "query_window", "group_id": "g1", "ts": 14, "window_index": 0},
                {"event_id": "e3", "type": "query_window", "group_id": "g1", "ts": 14, "window_index": 1},
                # At ts=14: r1 has 4 inflight in W0 [8,10), 8 inflight in W1 [10,14), remaining(1)=2.
                # Submitting r2 (units=1, min_admission_sec=1) needs (2 + 1) * 1 = 3 > 2 -> rejected!
                {"event_id": "e4", "type": "submit", "group_id": "g1", "task_id": "r2", "ts": 14, "units": 1},
                # At ts=20 (W2): r1 inflight in W2 is 0, remaining(2)=10 >= (2+1)*1=3 -> accepted!
                {"event_id": "e5", "type": "submit", "group_id": "g1", "task_id": "r2", "ts": 20, "units": 1},
                {"event_id": "e6", "type": "query_group", "group_id": "g1", "ts": 22},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)

        q0, q1, qg = out["queries"]
        self.assertEqual(q0["inflight_units"], 4)
        self.assertEqual(q0["active_task_ids"], ["r1"])
        self.assertEqual(q1["inflight_units"], 8)
        self.assertEqual(q1["remaining_units"], 2)
        self.assertEqual(q1["active_task_ids"], ["r1"])

        r4 = out["event_results"][3]
        self.assertEqual(r4["status"], "rejected")
        self.assertEqual(r4["reason"], "window_quota_exceeded")
        self.assertEqual(r4["blocking_window"], 1)
        self.assertEqual(r4["earliest_schedulable_ts"], 20)

        r5 = out["event_results"][4]
        self.assertEqual(r5["status"], "accepted")

        # At ts=22: r1 ran [8,22) => W0:4, W1:20 (overrun 10!), W2:4; r2 ran [20,22) => W2:2.
        self.assertEqual(qg["windows"]["0"]["inflight_units"], 4)
        self.assertEqual(qg["windows"]["1"]["inflight_units"], 20)
        self.assertEqual(qg["windows"]["1"]["overrun_units"], 10)
        self.assertEqual(qg["windows"]["2"]["inflight_units"], 6)
        self.assertEqual(out["tasks"]["r1"]["per_window_usage"], {"0": 4, "1": 20, "2": 4})
        self.assertEqual(out["tasks"]["r2"]["per_window_usage"], {"2": 2})

    def test_streaming_min_admission_sec_horizon_clamping_and_earliest(self) -> None:
        base_payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 0, "end": 6, "units": 1},
            ],
        }
        # Remaining in W0 is 4. Submitting units=2, min_admission_sec=3 at ts=6:
        # At ts=6: horizon=min(3,4)=3, req=6>4 -> rejected!
        # At ts=8: horizon=min(3,2)=2, req=4<=4 -> ACCEPTED at t=8!
        ev_sub = {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 6, "units": 2, "min_admission_sec": 3}
        p = copy.deepcopy(base_payload)
        p["events"].append(ev_sub)
        out = engine.run(p)
        assert_conservation_invariants(self, out)
        r2 = out["event_results"][1]
        self.assertEqual(r2["status"], "rejected")
        self.assertEqual(r2["blocking_window"], 0)
        self.assertEqual(r2["earliest_schedulable_ts"], 8)
        replay_verify_earliest(self, base_payload, ev_sub, 8)

    def test_streaming_unschedulable_returns_none(self) -> None:
        base_payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 4, "exhaustion_policy": "report"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 0, "units": 2},
            ],
        }
        # Running streaming r1 uses 2; adding 3 needs (2+3)*1 = 5 > limit 4 in EVERY future window!
        ev_sub = {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "r2", "ts": 1, "units": 3}
        p = copy.deepcopy(base_payload)
        p["events"].append(ev_sub)
        out = engine.run(p)
        r2 = out["event_results"][1]
        self.assertEqual(r2["status"], "rejected")
        self.assertIsNone(r2["earliest_schedulable_ts"])
        replay_verify_earliest(self, base_payload, ev_sub, None, search_horizon=40)

    # ------------------------------------------------------------------
    # 4. Mid-flight resize (streaming & scheduled), preempt & resume
    # ------------------------------------------------------------------
    def test_cross_window_streaming_resize_up_reject_and_down_accept(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 8, "units": 2},
                # At ts=13: W0 has 4, W1 has 6 (rem=4). Upward resize to 5 needs 5 > 4 -> rejected!
                {"event_id": "e2", "type": "resize", "task_id": "r1", "ts": 13, "new_units": 5},
                # Upward resize to 4 needs 4 <= 4 -> accepted! Crystallizes [8, 13, 2] (W0:4, W1:6).
                {"event_id": "e3", "type": "resize", "task_id": "r1", "ts": 13, "new_units": 4},
                # Downward resize at ts=14 to 1 -> always accepted! Crystallizes [13, 14, 4] (W1:+4 -> 10).
                {"event_id": "e4", "type": "resize", "task_id": "r1", "ts": 14, "new_units": 1},
                {"event_id": "e5", "type": "complete", "task_id": "r1", "ts": 22},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["reason"], "window_quota_exceeded")
        self.assertEqual(out["event_results"][1]["blocking_window"], 1)
        self.assertEqual(out["event_results"][1]["earliest_schedulable_ts"], 20)
        self.assertEqual(out["event_results"][2]["status"], "accepted")
        self.assertEqual(out["event_results"][3]["status"], "accepted")
        self.assertEqual(out["tasks"]["r1"]["segments"], [[8, 13, 2], [13, 14, 4], [14, 22, 1]])
        # W0: [8,10)*2 = 4; W1: [10,13)*2 + [13,14)*4 + [14,20)*1 = 6+4+6 = 16; W2: [20,22)*1 = 2
        self.assertEqual(out["tasks"]["r1"]["per_window_usage"], {"0": 4, "1": 16, "2": 2})

    def test_scheduled_task_resize_atomic_up_and_down_across_windows(self) -> None:
        base_payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10, "max_concurrent_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 5, "end": 15, "units": 1, "ts": 5},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "s2", "start": 10, "end": 15, "units": 1, "ts": 5},
            ],
        }
        # W0 has 5 (rem=5), W1 has 5 + 5 = 10 (rem=0).
        # Scaling s1 up from 1 to 2 at ts=7 adds +1 on [7, 15): W0 +3 (8<=10 OK), W1 +5 (15>10 FAIL W1)!
        # Earliest t in [7, 15): none because W1 is full (rem=0), so earliest=None!
        ev_bad = {"event_id": "e3", "type": "resize", "task_id": "s1", "ts": 7, "new_units": 2}
        p = copy.deepcopy(base_payload)
        p["events"].append(ev_bad)
        out = engine.run(p)
        assert_conservation_invariants(self, out)
        r3 = out["event_results"][2]
        self.assertEqual(r3["status"], "rejected")
        self.assertEqual(r3["reason"], "window_quota_exceeded")
        self.assertEqual(r3["blocking_window"], 1)
        self.assertIsNone(r3["earliest_schedulable_ts"])
        # Zero mutation on rejected resize:
        self.assertEqual(out["tasks"]["s1"]["segments"], [[5, 15, 1]])
        self.assertEqual(out["tasks"]["s1"]["units"], 1)

        # Now scale down s2 at ts=12 to 0, freeing [12, 15) = 3 in W1, then scale s1 up at ts=12 to 2 -> succeeds!
        p["events"].extend([
            {"event_id": "e4", "type": "resize", "task_id": "s2", "ts": 12, "new_units": 0},
            {"event_id": "e5", "type": "resize", "task_id": "s1", "ts": 12, "new_units": 2},
        ])
        out2 = engine.run(p)
        assert_conservation_invariants(self, out2)
        self.assertEqual(out2["event_results"][3]["status"], "accepted")
        self.assertEqual(out2["event_results"][4]["status"], "accepted")
        self.assertEqual(out2["tasks"]["s1"]["segments"], [[5, 12, 1], [12, 15, 2]])
        self.assertEqual(out2["tasks"]["s2"]["segments"], [[10, 12, 1], [12, 15, 0]])
        self.assertEqual(out2["groups"]["g1"]["windows"]["1"]["committed_units"], 10)

    def test_cross_window_preempt_gap_zero_cost_and_resume_admission(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 6}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 7, "units": 2},
                {"event_id": "e2", "type": "preempt", "task_id": "r1", "ts": 12},
                # Fill remaining 2 units of W1 ([10,12)*2=4 used; add [15,17)*1=2 -> W1=6/6).
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 15, "end": 17, "units": 1},
                # Resume at ts=18 fails W1 (rem=0 < 2), earliest=20!
                {"event_id": "e4", "type": "resume", "task_id": "r1", "ts": 18},
                # Resume at ts=25 (gap [12, 25) costs 0!) succeeds.
                {"event_id": "e5", "type": "resume", "task_id": "r1", "ts": 25},
                {"event_id": "e6", "type": "complete", "task_id": "r1", "ts": 28},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][3]["status"], "rejected")
        self.assertEqual(out["event_results"][3]["blocking_window"], 1)
        self.assertEqual(out["event_results"][3]["earliest_schedulable_ts"], 20)
        self.assertEqual(out["event_results"][4]["status"], "accepted")
        self.assertEqual(out["tasks"]["r1"]["total_active_sec"], 8)  # 5 + 3
        self.assertEqual(out["tasks"]["r1"]["per_window_usage"], {"0": 6, "1": 4, "2": 6})
        self.assertEqual(out["tasks"]["r1"]["segments"], [[7, 12, 2], [25, 28, 2]])

    # ------------------------------------------------------------------
    # 5. Carryover propagation & downstream carryover protection
    # ------------------------------------------------------------------
    def test_carryover_cap_start_window_and_downstream_protection(self) -> None:
        base_payload = {
            "groups": {
                "g1": {
                    "window_sec": 10,
                    "epoch_offset": 0,
                    "limit_units": 4,
                    "carryover_cap": 2,
                    "carryover_start_window": 0,
                },
            },
            "events": [
                # W0 empty -> carry_in(1)=2 -> eff(1)=6. Schedule 6 units in W1!
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 10, "end": 16, "units": 1, "ts": 0},
            ],
        }
        # Now try scheduling 3 units in W0 [0, 3): W0 would have unused=1 -> carry_in(1)=1 -> eff(1)=5 < 6!
        # Must reject with blocking_window=1, and earliest_schedulable_ts=20!
        ev_bad = {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 0, "end": 3, "units": 1, "ts": 0}
        p = copy.deepcopy(base_payload)
        p["events"].append(ev_bad)
        out = engine.run(p)
        assert_conservation_invariants(self, out)
        r2 = out["event_results"][1]
        self.assertEqual(r2["status"], "rejected")
        self.assertEqual(r2["reason"], "window_quota_exceeded")
        self.assertEqual(r2["blocking_window"], 1)
        self.assertEqual(r2["earliest_schedulable_ts"], 20)
        replay_verify_earliest(self, base_payload, ev_bad, 20)

        # Scheduling 2 units in W0 [0, 2) leaves unused=2 -> carry_in(1)=2 -> eff(1)=6 >= 6 -> ACCEPTED!
        p2 = copy.deepcopy(base_payload)
        p2["events"].append(
            {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 0, "end": 2, "units": 1, "ts": 0}
        )
        out2 = engine.run(p2)
        assert_conservation_invariants(self, out2)
        self.assertEqual(out2["event_results"][1]["status"], "accepted")
        self.assertEqual(out2["groups"]["g1"]["windows"]["1"]["carryover_in"], 2)
        self.assertEqual(out2["groups"]["g1"]["windows"]["1"]["effective_limit"], 6)
        self.assertEqual(out2["groups"]["g1"]["windows"]["1"]["remaining_units"], 0)

    def test_carryover_multi_hop_downstream_protection(self) -> None:
        # W0 unused=4->carry(1)=2->eff(1)=6; W1 uses 4 -> unused=2->carry(2)=2->eff(2)=6; W2 uses 6!
        base_payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 4, "carryover_cap": 2, "carryover_start_window": 0}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 10, "end": 14, "units": 1, "ts": 0},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 20, "end": 26, "units": 1, "ts": 0},
            ],
        }
        # Adding 3 in W0 -> carry(1)=1 -> eff(1)=5 (>=4 OK in W1!) -> unused(1)=1 -> carry(2)=1 -> eff(2)=5 < 6 (FAILS W2!)
        ev_bad = {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j3", "start": 0, "end": 3, "units": 1, "ts": 0}
        p = copy.deepcopy(base_payload)
        p["events"].append(ev_bad)
        out = engine.run(p)
        assert_conservation_invariants(self, out)
        r3 = out["event_results"][2]
        self.assertEqual(r3["status"], "rejected")
        self.assertEqual(r3["blocking_window"], 2)
        self.assertEqual(r3["earliest_schedulable_ts"], 30)
        replay_verify_earliest(self, base_payload, ev_bad, 30)

    def test_carryover_start_window_nonzero_and_streaming_inflight_carryover(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10, "carryover_cap": 5, "carryover_start_window": 2}},
            "events": [
                {"event_id": "e1", "type": "query_window", "group_id": "g1", "ts": 15, "window_index": 1},
                {"event_id": "e2", "type": "query_window", "group_id": "g1", "ts": 23, "window_index": 2},
                # Running task starts at 23 -> in W2 [23,30)=7 inflight -> unused(2)=3 -> carry(3)=3 -> eff(3)=13!
                {"event_id": "e3", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 23, "units": 1},
                {"event_id": "e4", "type": "query_window", "group_id": "g1", "ts": 35, "window_index": 3},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        q1, q2, q3 = out["queries"]
        self.assertEqual(q1["carryover_in"], 0)
        self.assertEqual(q2["carryover_in"], 0)
        self.assertEqual(q3["carryover_in"], 3)
        self.assertEqual(q3["effective_limit"], 13)
        self.assertEqual(q3["inflight_units"], 5)
        self.assertEqual(q3["remaining_units"], 8)

    # ------------------------------------------------------------------
    # 6. Auto-preemption: floor arithmetic, tie-breaking, boundary safety
    # ------------------------------------------------------------------
    def test_auto_preempt_victim_ordering_and_integer_floor(self) -> None:
        # Order: (priority ASC, last_start_ts DESC, task_id DESC)
        payload = {
            "groups": {
                "g1": {"window_sec": 20, "limit_units": 15, "exhaustion_policy": "auto_preempt"},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "t_high", "ts": 0, "units": 2, "priority": 10},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "t_a", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e3", "type": "submit", "group_id": "g1", "task_id": "t_b", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e4", "type": "submit", "group_id": "g1", "task_id": "t_late", "ts": 1, "units": 2, "priority": 1},
                {"event_id": "e5", "type": "checkpoint", "ts": 15},
            ],
        }
        # Trace:
        # [0, 1): t_high(2)+t_a(2)+t_b(2)=6 -> used=6, rem=9.
        # At ts=1: t_late(2) joins -> active=8, rem=9.
        # [1, 2): floor(9/8)=1 slot -> used=14, rem=1!
        # At t=2 (<15): rem=1 < active=8 -> must preempt ALL (each has units=2 > 1)!
        # Order: priority=1 before priority=10; last_start_ts=1 (t_late) before 0 (t_b, t_a); task_id "t_b" > "t_a"!
        # Exact victim order: ["t_late", "t_b", "t_a", "t_high"] all at ts=2!
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual([p["task_id"] for p in out["auto_preemptions"]], ["t_late", "t_b", "t_a", "t_high"])
        self.assertTrue(all(p["ts"] == 2 for p in out["auto_preemptions"]))
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["committed_units"], 14)
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["overrun_units"], 0)

    def test_auto_preempt_partial_preemption_and_no_false_preemption_at_exact_boundaries(self) -> None:
        # Case A: completes right when remaining == 0 -> NOT preempted!
        p_complete = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 4, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "j1", "ts": 0, "units": 1},
                {"event_id": "e2", "type": "complete", "task_id": "j1", "ts": 4},
            ],
        }
        out_c = engine.run(p_complete)
        assert_conservation_invariants(self, out_c)
        self.assertEqual(out_c["auto_preemptions"], [])
        self.assertEqual(out_c["tasks"]["j1"]["state"], "completed")
        self.assertEqual(out_c["tasks"]["j1"]["total_usage_units"], 4)

        # Case B: hits window boundary right when remaining == 0 -> NOT preempted!
        p_boundary = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 4, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "j1", "ts": 6, "units": 1},
                {"event_id": "e2", "type": "complete", "task_id": "j1", "ts": 14},
            ],
        }
        out_b = engine.run(p_boundary)
        assert_conservation_invariants(self, out_b)
        self.assertEqual(out_b["auto_preemptions"], [])
        self.assertEqual(out_b["tasks"]["j1"]["state"], "completed")
        self.assertEqual(out_b["tasks"]["j1"]["per_window_usage"], {"0": 4, "1": 4})

        # Case C: partial preemption (victim 1 preempted at t=1, high-priority survivor runs to t=2, zero-unit untouched)
        p_partial = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 6, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "hi", "ts": 0, "units": 2, "priority": 5},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "lo", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e3", "type": "submit", "group_id": "g1", "task_id": "zero", "ts": 0, "units": 0, "priority": -99},
                {"event_id": "e4", "type": "checkpoint", "ts": 10},
            ],
        }
        out_p = engine.run(p_partial)
        assert_conservation_invariants(self, out_p)
        self.assertEqual([(p["task_id"], p["ts"]) for p in out_p["auto_preemptions"]], [("lo", 1), ("hi", 2)])
        self.assertEqual(out_p["tasks"]["zero"]["state"], "running")
        self.assertEqual(out_p["groups"]["g1"]["windows"]["0"]["committed_units"], 6)

    def test_auto_preempt_with_carryover_and_checkpoint_associativity(self) -> None:
        base_events = [
            {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 8, "units": 1},
        ]
        cfg = {"g1": {"window_sec": 10, "limit_units": 4, "carryover_cap": 2, "exhaustion_policy": "auto_preempt"}}

        out_single = engine.run({"groups": cfg, "events": base_events + [{"event_id": "c1", "type": "checkpoint", "ts": 20}]})
        split_events = base_events + [
            {"event_id": f"c_{t}", "type": "checkpoint", "ts": t} for t in range(9, 21)
        ]
        out_split = engine.run({"groups": cfg, "events": split_events})

        assert_conservation_invariants(self, out_single)
        assert_conservation_invariants(self, out_split)
        # W0 uses [8,10)=2 -> carry(1)=2 -> eff(1)=6 -> r1 runs [10,16)=6, preempted at ts=16!
        self.assertEqual(out_single["auto_preemptions"], out_split["auto_preemptions"])
        self.assertEqual(len(out_single["auto_preemptions"]), 1)
        self.assertEqual(out_single["auto_preemptions"][0]["ts"], 16)
        self.assertEqual(out_single["tasks"]["r1"]["per_window_usage"], {"0": 2, "1": 6})
        self.assertEqual(out_single["groups"], out_split["groups"])
        self.assertEqual(out_single["tasks"], out_split["tasks"])

    # ------------------------------------------------------------------
    # 7. Idempotency, late terminal reconciliation & multi-group isolation
    # ------------------------------------------------------------------
    def test_idempotent_event_id_dedup_zero_mutation(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 4, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 0, "units": 1},
                # Duplicate of e1 with a FUTURE ts=99 must NOT advance clock or trigger auto_preempt!
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 99, "units": 1},
                {"event_id": "e2", "type": "complete", "task_id": "r1", "ts": 3},
                {"event_id": "e2", "type": "complete", "task_id": "r1", "ts": 3},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["final_ts"], 3)
        self.assertEqual(out["auto_preemptions"], [])
        self.assertEqual(out["event_results"][1]["status"], "duplicate")
        self.assertEqual(out["event_results"][1]["reason"], "duplicate_event_id")
        self.assertEqual(out["event_results"][3]["status"], "duplicate")
        self.assertEqual(out["event_results"][3]["reason"], "duplicate_event_id")
        self.assertEqual(out["tasks"]["r1"]["total_usage_units"], 3)

    def test_late_terminal_reconciliation_retracts_phantom_windows(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 5, "units": 2},
                {"event_id": "e2", "type": "checkpoint", "ts": 25},
                {"event_id": "e3", "type": "query_group", "group_id": "g1", "ts": 25},
                # Late completion at ts=8 (< clock=25, >= active_start_ts=5)!
                {"event_id": "e4", "type": "complete", "task_id": "r1", "ts": 8},
                {"event_id": "e5", "type": "query_group", "group_id": "g1", "ts": 25},
                # Second streaming task with late cancel BEFORE active_start_ts -> rejected!
                {"event_id": "e6", "type": "submit", "group_id": "g1", "task_id": "r2", "ts": 25, "units": 1},
                {"event_id": "e7", "type": "cancel", "task_id": "r2", "ts": 24},
                {"event_id": "e8", "type": "checkpoint", "ts": 35},
                # Late cancel right at active_start_ts=25 -> 0 usage, retracts W2 & W3 phantom usage!
                {"event_id": "e9", "type": "cancel", "task_id": "r2", "ts": 25},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        q_before, q_after = out["queries"]
        self.assertEqual(q_before["windows"]["0"]["inflight_units"], 10)
        self.assertEqual(q_before["windows"]["1"]["inflight_units"], 20)
        self.assertEqual(q_before["windows"]["2"]["inflight_units"], 10)

        # After late complete at ts=8: clock stays 25, W0 has committed 6, W1/W2 retracted to 0!
        self.assertEqual(q_after["ts"], 25)
        self.assertEqual(q_after["windows"]["0"]["committed_units"], 6)
        self.assertEqual(q_after["windows"]["0"]["inflight_units"], 0)
        self.assertNotIn("1", q_after["windows"])
        self.assertEqual(q_after["windows"]["2"]["total_used_units"], 0)

        self.assertEqual(out["tasks"]["r1"]["terminal_ts"], 8)
        self.assertEqual(out["tasks"]["r1"]["total_usage_units"], 6)
        self.assertEqual(out["tasks"]["r1"]["per_window_usage"], {"0": 6})

        self.assertEqual(out["event_results"][6]["status"], "rejected")
        self.assertEqual(out["event_results"][6]["reason"], "timestamp_before_last_transition")
        self.assertEqual(out["event_results"][8]["status"], "accepted")
        self.assertEqual(out["tasks"]["r2"]["total_usage_units"], 0)
        self.assertEqual(out["tasks"]["r2"]["per_window_usage"], {})
        self.assertEqual(out["final_ts"], 35)

    def test_out_of_order_submit_resize_preempt_resume_rejected(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 50}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 10, "units": 1},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "r2", "ts": 9, "units": 1},
                {"event_id": "e3", "type": "resize", "task_id": "r1", "ts": 9, "new_units": 2},
                {"event_id": "e4", "type": "preempt", "task_id": "r1", "ts": 9},
                {"event_id": "e5", "type": "preempt", "task_id": "r1", "ts": 12},
                {"event_id": "e6", "type": "resume", "task_id": "r1", "ts": 11},
                {"event_id": "e7", "type": "complete", "task_id": "r1", "ts": 11},
                {"event_id": "e8", "type": "complete", "task_id": "r1", "ts": 12},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][1]["reason"], "out_of_order_event")
        self.assertEqual(out["event_results"][2]["reason"], "out_of_order_event")
        self.assertEqual(out["event_results"][3]["reason"], "out_of_order_event")
        self.assertEqual(out["event_results"][4]["status"], "accepted")
        self.assertEqual(out["event_results"][5]["reason"], "out_of_order_event")
        self.assertEqual(out["event_results"][6]["reason"], "timestamp_before_last_transition")
        self.assertEqual(out["event_results"][7]["status"], "accepted")

    def test_multi_group_strict_isolation_and_aliases(self) -> None:
        payload = {
            "tenants": [
                {"tenant_id": "t_b", "window_size": 10, "epoch_offset": 3, "hard_limit": 5, "exhaustion_policy": "auto_preempt"},
                {"tenant_id": "t_a", "window_size": 10, "epoch_offset": 0, "hard_limit": 4, "carryover_cap": 2},
            ],
            "events": [
                {"event_id": "e1", "type": "schedule", "tenant_id": "t_a", "task_id": "a1", "start_ts": 8, "end_ts": 12, "units": 1},
                {"event_id": "e2", "type": "start", "tenant_id": "t_b", "task_id": "b1", "ts": 8, "units": 2},
                {"event_id": "e3", "type": "tick", "ts": 15},
                {"event_id": "e4", "type": "query_tenant", "tenant_id": "t_a", "ts": 15},
                {"event_id": "e5", "type": "query_tenant", "tenant_id": "t_b", "ts": 15},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        # t_a: [8,12) -> W0=2, W1=2 (carry_in(1)=2 -> eff(1)=6, rem(1)=4). Unaffected by t_b!
        qa, qb = out["queries"]
        self.assertEqual(qa["windows"]["0"]["committed_units"], 2)
        self.assertEqual(qa["windows"]["1"]["carryover_in"], 2)
        self.assertEqual(qa["windows"]["1"]["committed_units"], 2)
        self.assertEqual(qa["windows"]["1"]["remaining_units"], 4)
        # t_b: window 0 is [3, 13), limit 5, b1 starts at 8 with units=2:
        # [8, 10) uses 4 -> rem=1 < 2 -> preempted at ts=10!
        self.assertEqual(len(out["auto_preemptions"]), 1)
        self.assertEqual(out["auto_preemptions"][0]["group_id"], "t_b")
        self.assertEqual(out["auto_preemptions"][0]["ts"], 10)
        self.assertEqual(qb["windows"]["0"]["committed_units"], 4)
        self.assertEqual(qb["windows"]["0"]["overrun_units"], 0)

    def test_zero_duration_zero_unit_and_zero_limit_edge_cases(self) -> None:
        payload = {
            "groups": {
                "g_zero": {"window_sec": 10, "limit_units": 0, "carryover_cap": 5},
                "g_norm": {"window_sec": 10, "limit_units": 4},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g_zero", "task_id": "z0", "start": 5, "end": 5, "units": 3},
                {"event_id": "e2", "type": "schedule", "group_id": "g_zero", "task_id": "z1", "start": 5, "end": 15, "units": 0},
                {"event_id": "e3", "type": "schedule", "group_id": "g_zero", "task_id": "z2", "start": 5, "end": 6, "units": 1},
                {"event_id": "e4", "type": "submit", "group_id": "g_zero", "task_id": "z3", "ts": 6, "units": 0},
                {"event_id": "e5", "type": "submit", "group_id": "g_zero", "task_id": "z4", "ts": 6, "units": 1},
                {"event_id": "e6", "type": "schedule", "group_id": "g_norm", "task_id": "n1", "start": 0, "end": 4, "units": 1},
                {"event_id": "e7", "type": "submit", "group_id": "g_norm", "task_id": "n2", "ts": 6, "units": 0},
                {"event_id": "e8", "type": "complete", "task_id": "n2", "ts": 15},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        self.assertEqual(out["event_results"][0]["status"], "accepted")
        self.assertEqual(out["tasks"]["z0"]["state"], "completed")
        self.assertEqual(out["event_results"][1]["status"], "accepted")
        self.assertEqual(out["event_results"][2]["status"], "rejected")
        self.assertIsNone(out["event_results"][2]["earliest_schedulable_ts"])
        self.assertEqual(out["event_results"][3]["status"], "accepted")
        self.assertEqual(out["event_results"][4]["status"], "rejected")
        self.assertIsNone(out["event_results"][4]["earliest_schedulable_ts"])
        self.assertEqual(out["event_results"][6]["status"], "accepted")
        self.assertEqual(out["tasks"]["n2"]["total_active_sec"], 9)
        self.assertEqual(out["tasks"]["n2"]["total_usage_units"], 0)

    def test_cli_invocation_matches_api(self) -> None:
        sample_path = STARTER_DIR / "sample.json"
        proc = subprocess.run(
            [sys.executable, str(STARTER_DIR / "engine.py"), str(sample_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        cli_out = json.loads(proc.stdout)
        api_out = engine.run(json.loads(sample_path.read_text(encoding="utf-8")))
        self.assertEqual(cli_out, api_out)
        assert_conservation_invariants(self, cli_out)

    # ------------------------------------------------------------------
    # 8. Randomized brute-force oracle fuzz tests (schedule & streaming)
    # ------------------------------------------------------------------
    def test_fuzz_schedule_earliest_ts_against_bruteforce_oracle(self) -> None:
        rng = random.Random(22725)
        for trial in range(120):
            w_sec = rng.choice([4, 5, 6, 8, 10])
            offset = rng.choice([-3, 0, 2, 5])
            limit = rng.choice([0, 3, 4, 6, 8, 10])
            carry_cap = rng.choice([0, 0, 2, 4, 6])
            carry_w0 = rng.choice([-1, 0, 1])
            max_conc = rng.choice([None, None, 2, 3, 5])
            cfg: Dict[str, Any] = {
                "window_sec": w_sec,
                "epoch_offset": offset,
                "limit_units": limit,
                "carryover_cap": carry_cap,
                "carryover_start_window": carry_w0,
                "max_concurrent_units": max_conc,
            }
            events: List[Dict[str, Any]] = []
            # Seed 2-5 existing scheduled tasks.
            n_seed = rng.randint(1, 5)
            for i in range(n_seed):
                s = rng.randint(0, 24)
                d = rng.randint(1, 10)
                u = rng.randint(1, 3)
                events.append(
                    {"event_id": f"s_{trial}_{i}", "type": "schedule", "group_id": "g", "task_id": f"j{i}", "start": s, "end": s + d, "units": u, "ts": s}
                )
            base_payload = {"groups": {"g": cfg}, "events": events}
            # Probe a new schedule event.
            ps = rng.randint(0, 20)
            pd = rng.randint(1, 16)
            pu = rng.randint(1, 4)
            probe_ev = {
                "event_id": f"p_{trial}",
                "type": "schedule",
                "group_id": "g",
                "task_id": "probe",
                "start": ps,
                "end": ps + pd,
                "units": pu,
                "ts": ps,
            }
            full_payload = copy.deepcopy(base_payload)
            full_payload["events"].append(probe_ev)
            out = engine.run(full_payload)
            assert_conservation_invariants(self, out)
            res = out["event_results"][-1]
            if res["status"] == "rejected":
                replay_verify_earliest(self, base_payload, probe_ev, res["earliest_schedulable_ts"], search_horizon=70)

    def test_fuzz_streaming_admission_earliest_ts_against_bruteforce_oracle(self) -> None:
        rng = random.Random(110410)
        for trial in range(100):
            w_sec = rng.choice([5, 6, 8, 10])
            offset = rng.choice([-2, 0, 3])
            limit = rng.choice([3, 5, 8, 12])
            carry_cap = rng.choice([0, 0, 2, 4])
            max_conc = rng.choice([None, None, 3, 5])
            policy = rng.choice(["report", "auto_preempt"])
            cfg: Dict[str, Any] = {
                "window_sec": w_sec,
                "epoch_offset": offset,
                "limit_units": limit,
                "carryover_cap": carry_cap,
                "max_concurrent_units": max_conc,
                "exhaustion_policy": policy,
            }
            events: List[Dict[str, Any]] = []
            # Add 0-2 scheduled tasks.
            for i in range(rng.randint(0, 2)):
                s = rng.randint(0, 20)
                d = rng.randint(1, 6)
                u = rng.randint(1, 2)
                events.append(
                    {"event_id": f"sc_{trial}_{i}", "type": "schedule", "group_id": "g", "task_id": f"s{i}", "start": s, "end": s + d, "units": u, "ts": 0}
                )
            # Add 0-2 streaming tasks at monotonic timestamps.
            cur_t = 0
            for i in range(rng.randint(0, 2)):
                cur_t += rng.randint(0, 4)
                u = rng.randint(1, 3)
                events.append(
                    {"event_id": f"st_{trial}_{i}", "type": "submit", "group_id": "g", "task_id": f"r{i}", "ts": cur_t, "units": u, "priority": rng.randint(0, 3)}
                )
            probe_t = cur_t + rng.randint(0, 6)
            probe_u = rng.randint(1, 4)
            probe_adm = rng.choice([1, 1, 2, 3, 4])
            base_payload = {"groups": {"g": cfg}, "events": events}
            probe_ev = {
                "event_id": f"p_{trial}",
                "type": "submit",
                "group_id": "g",
                "task_id": "probe",
                "ts": probe_t,
                "units": probe_u,
                "min_admission_sec": probe_adm,
            }
            full_payload = copy.deepcopy(base_payload)
            full_payload["events"].append(probe_ev)
            out = engine.run(full_payload)
            assert_conservation_invariants(self, out)
            res = out["event_results"][-1]
            if res["status"] == "rejected":
                replay_verify_earliest(self, base_payload, probe_ev, res["earliest_schedulable_ts"], search_horizon=70)

    def test_fuzz_scheduled_resize_earliest_ts_against_bruteforce_oracle(self) -> None:
        rng = random.Random(99922725)
        for trial in range(80):
            w_sec = rng.choice([5, 8, 10])
            limit = rng.choice([4, 6, 10])
            carry_cap = rng.choice([0, 2, 4])
            max_conc = rng.choice([None, 3, 4])
            cfg = {
                "window_sec": w_sec,
                "limit_units": limit,
                "carryover_cap": carry_cap,
                "max_concurrent_units": max_conc,
            }
            s0 = rng.randint(0, 8)
            e0 = s0 + rng.randint(4, 15)
            events: List[Dict[str, Any]] = [
                {"event_id": f"base_{trial}", "type": "schedule", "group_id": "g", "task_id": "target", "start": s0, "end": e0, "units": 1, "ts": 0},
            ]
            for i in range(rng.randint(1, 3)):
                s = rng.randint(0, 20)
                d = rng.randint(1, 6)
                events.append(
                    {"event_id": f"bg_{trial}_{i}", "type": "schedule", "group_id": "g", "task_id": f"bg{i}", "start": s, "end": s + d, "units": rng.randint(1, 2), "ts": 0}
                )
            base_payload = {"groups": {"g": cfg}, "events": events}
            base_out = engine.run(base_payload)
            if base_out["event_results"][0]["status"] != "accepted":
                continue
            rt = rng.randint(s0, e0 - 1)
            new_u = rng.randint(2, 4)
            probe_ev = {"event_id": f"rz_{trial}", "type": "resize", "task_id": "target", "ts": rt, "new_units": new_u}
            full_payload = copy.deepcopy(base_payload)
            full_payload["events"].append(probe_ev)
            out = engine.run(full_payload)
            assert_conservation_invariants(self, out)
            res = out["event_results"][-1]
            if res["status"] == "rejected":
                replay_verify_earliest(self, base_payload, probe_ev, res["earliest_schedulable_ts"], search_horizon=e0 - rt + 2)

    def test_fuzz_auto_preempt_against_slot_by_slot_oracle(self) -> None:
        """Compare fast-jumping auto_preempt against a literal 1-slot-at-a-time reference simulator."""
        rng = random.Random(2272501)
        for trial in range(80):
            w_sec = rng.choice([4, 5, 6, 8, 10])
            offset = rng.choice([-2, 0, 3])
            limit = rng.choice([3, 4, 6, 9, 12])
            carry_cap = rng.choice([0, 0, 2, 4])
            carry_w0 = rng.choice([0, 1])
            cfg = {
                "window_sec": w_sec,
                "epoch_offset": offset,
                "limit_units": limit,
                "carryover_cap": carry_cap,
                "carryover_start_window": carry_w0,
                "exhaustion_policy": "auto_preempt",
            }
            events: List[Dict[str, Any]] = []
            # Optional scheduled background reservations
            for i in range(rng.randint(0, 2)):
                s = rng.randint(0, 18)
                d = rng.randint(1, 5)
                events.append(
                    {"event_id": f"sc_{trial}_{i}", "type": "schedule", "group_id": "g", "task_id": f"s{i}", "start": s, "end": s + d, "units": rng.randint(1, 2), "ts": 0}
                )
            # Submit 1-4 streaming tasks at monotonic times, then jump forward to final checkpoint
            cur_t = 0
            for i in range(rng.randint(1, 4)):
                cur_t += rng.randint(0, 3)
                events.append(
                    {
                        "event_id": f"sub_{trial}_{i}",
                        "type": "submit",
                        "group_id": "g",
                        "task_id": f"r{i}",
                        "ts": cur_t,
                        "units": rng.randint(0, 3),
                        "priority": rng.randint(0, 2),
                    }
                )
            end_t = cur_t + rng.randint(5, 25)
            fast_events = events + [{"event_id": f"cp_end_{trial}", "type": "checkpoint", "ts": end_t}]
            # Literal 1-tick-at-a-time events between every timestamp up to end_t:
            tick_events: List[Dict[str, Any]] = []
            last_ev_t = 0
            ev_seq = 0
            for ev in events:
                ev_t = ev["ts"]
                for step_t in range(last_ev_t + 1, ev_t + 1):
                    ev_seq += 1
                    tick_events.append({"event_id": f"tk_{trial}_{ev_seq}", "type": "checkpoint", "ts": step_t})
                tick_events.append(ev)
                last_ev_t = ev_t
            for step_t in range(last_ev_t + 1, end_t + 1):
                ev_seq += 1
                tick_events.append({"event_id": f"tk_{trial}_{ev_seq}", "type": "checkpoint", "ts": step_t})

            out_fast = engine.run({"groups": {"g": cfg}, "events": fast_events})
            out_tick = engine.run({"groups": {"g": cfg}, "events": tick_events})
            assert_conservation_invariants(self, out_fast)
            assert_conservation_invariants(self, out_tick)
            self.assertEqual(out_fast["auto_preemptions"], out_tick["auto_preemptions"], f"trial={trial}")
            self.assertEqual(out_fast["groups"], out_tick["groups"], f"trial={trial}")
            self.assertEqual(out_fast["tasks"], out_tick["tasks"], f"trial={trial}")

    def test_fuzz_resume_and_streaming_resize_earliest_ts(self) -> None:
        rng = random.Random(2272502)
        for trial in range(60):
            w_sec = rng.choice([5, 8, 10])
            limit = rng.choice([4, 6, 10])
            carry_cap = rng.choice([0, 2, 4])
            max_conc = rng.choice([None, 3, 5])
            policy = rng.choice(["report", "auto_preempt"])
            cfg = {
                "window_sec": w_sec,
                "limit_units": limit,
                "carryover_cap": carry_cap,
                "max_concurrent_units": max_conc,
                "exhaustion_policy": policy,
            }
            events: List[Dict[str, Any]] = [
                {"event_id": f"s0_{trial}", "type": "schedule", "group_id": "g", "task_id": "s0", "start": rng.randint(0, 12), "end": rng.randint(13, 18), "units": 1, "ts": 0},
                {"event_id": f"r0_{trial}", "type": "submit", "group_id": "g", "task_id": "r0", "ts": 0, "units": 1},
                {"event_id": f"p0_{trial}", "type": "preempt", "task_id": "r0", "ts": 2},
            ]
            if rng.random() < 0.5:
                events.append({"event_id": f"r1_{trial}", "type": "submit", "group_id": "g", "task_id": "r1", "ts": 3, "units": rng.randint(1, 2)})
            base_payload = {"groups": {"g": cfg}, "events": events}
            base_out = engine.run(base_payload)
            if base_out["tasks"].get("r0", {}).get("state") != "preempted":
                continue
            rt = rng.randint(4, 12)
            probe_ev = {
                "event_id": f"res_{trial}",
                "type": "resume",
                "task_id": "r0",
                "ts": rt,
                "min_admission_sec": rng.choice([1, 2, 3]),
            }
            full_payload = copy.deepcopy(base_payload)
            full_payload["events"].append(probe_ev)
            out = engine.run(full_payload)
            assert_conservation_invariants(self, out)
            res = out["event_results"][-1]
            if res["status"] == "rejected":
                replay_verify_earliest(self, base_payload, probe_ev, res["earliest_schedulable_ts"], search_horizon=60)

    def test_fuzz_mixed_multi_group_lifecycle_and_determinism(self) -> None:
        rng = random.Random(2272503)
        for trial in range(40):
            groups_cfg = {
                "g_report": {
                    "window_sec": rng.choice([5, 7, 10]),
                    "epoch_offset": rng.choice([-3, 0, 2]),
                    "limit_units": rng.choice([4, 6, 10]),
                    "carryover_cap": rng.choice([0, 2, 4]),
                    "max_concurrent_units": rng.choice([None, 3, 5]),
                    "exhaustion_policy": "report",
                },
                "g_auto": {
                    "window_sec": rng.choice([5, 8, 10]),
                    "epoch_offset": rng.choice([-1, 0, 4]),
                    "limit_units": rng.choice([4, 8, 12]),
                    "carryover_cap": rng.choice([0, 3]),
                    "max_concurrent_units": rng.choice([None, 4]),
                    "exhaustion_policy": "auto_preempt",
                },
            }
            events: List[Dict[str, Any]] = []
            task_ids: List[str] = []
            cur_t = 0
            for step in range(25):
                cur_t += rng.randint(0, 3)
                gid = rng.choice(["g_report", "g_auto"])
                action = rng.choice(["schedule", "submit", "resize", "preempt", "resume", "complete", "cancel", "checkpoint", "query_window", "query_group", "dup"])
                eid = f"ev_{trial}_{step}"
                if action == "dup" and events:
                    events.append(copy.deepcopy(rng.choice(events)))
                elif action == "schedule":
                    tid = f"t_{step}"
                    task_ids.append(tid)
                    s = max(0, cur_t + rng.randint(-2, 6))
                    events.append({"event_id": eid, "type": "schedule", "group_id": gid, "task_id": tid, "start": s, "end": s + rng.randint(0, 8), "units": rng.randint(0, 3), "ts": cur_t})
                elif action == "submit":
                    tid = f"t_{step}"
                    task_ids.append(tid)
                    events.append({"event_id": eid, "type": "submit", "group_id": gid, "task_id": tid, "ts": cur_t, "units": rng.randint(0, 3), "priority": rng.randint(0, 3), "min_admission_sec": rng.randint(1, 3)})
                elif action == "resize" and task_ids:
                    events.append({"event_id": eid, "type": "resize", "task_id": rng.choice(task_ids), "ts": cur_t, "new_units": rng.randint(0, 4)})
                elif action == "preempt" and task_ids:
                    events.append({"event_id": eid, "type": "preempt", "task_id": rng.choice(task_ids), "ts": cur_t})
                elif action == "resume" and task_ids:
                    events.append({"event_id": eid, "type": "resume", "task_id": rng.choice(task_ids), "ts": cur_t, "min_admission_sec": rng.randint(1, 2)})
                elif action in ("complete", "cancel") and task_ids:
                    # Mix of current-time and late terminal reports!
                    term_t = max(0, cur_t - rng.choice([0, 0, 1, 3, 6]))
                    events.append({"event_id": eid, "type": action, "task_id": rng.choice(task_ids), "ts": term_t})
                elif action == "query_window":
                    events.append({"event_id": eid, "type": "query_window", "group_id": gid, "ts": cur_t})
                elif action == "query_group":
                    events.append({"event_id": eid, "type": "query_group", "group_id": gid, "ts": cur_t})
                else:
                    events.append({"event_id": eid, "type": "checkpoint", "ts": cur_t})

            payload = {"groups": groups_cfg, "events": events}
            out1 = engine.run(payload)
            out2 = engine.run(payload)
            self.assertEqual(out1, out2)
            assert_conservation_invariants(self, out1)

    def test_empty_events_and_all_validation_rejections(self) -> None:
        out_empty = engine.run({"initial_ts": 42, "groups": {"g1": {"window_sec": 10, "limit_units": 5}}, "events": []})
        self.assertEqual(out_empty["final_ts"], 42)
        assert_conservation_invariants(self, out_empty)

        payload = {
            "groups": {"g1": {"window_sec": 10, "limit_units": 10}},
            "events": [
                {"event_id": "v1", "type": "schedule", "group_id": "nope", "task_id": "a", "start": 0, "end": 2, "units": 1},
                {"event_id": "v2", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 0, "end": 2, "units": -1},
                {"event_id": "v3", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 5, "end": 2, "units": 1},
                {"event_id": "v4", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 0, "end": 2, "units": 1},
                {"event_id": "v5", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 3, "end": 4, "units": 1},
                {"event_id": "v6", "type": "resize", "task_id": "missing", "ts": 5, "new_units": 2},
                {"event_id": "v7", "type": "preempt", "task_id": "a", "ts": 5},
                {"event_id": "v8", "type": "resume", "task_id": "a", "ts": 5},
                {"event_id": "v9", "type": "query_window", "group_id": "nope", "ts": 5},
                {"event_id": "v10", "type": "query_group", "group_id": "nope", "ts": 5},
                {"event_id": "v11", "type": "bogus_op", "ts": 5},
            ],
        }
        out = engine.run(payload)
        assert_conservation_invariants(self, out)
        reasons = [r["reason"] for r in out["event_results"]]
        self.assertEqual(
            reasons,
            [
                "unknown_group",
                "invalid_units",
                "invalid_interval",
                None,
                "duplicate_task_id",
                "unknown_task",
                "not_running",
                "not_preempted",
                "unknown_group",
                "unknown_group",
                "unknown_event_type",
            ],
        )


if __name__ == "__main__":
    unittest.main()
