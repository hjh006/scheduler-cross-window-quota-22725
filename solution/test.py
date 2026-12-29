#!/usr/bin/env python3
"""20 self-verification tests for Order #22725 / Bid #110410 Cross-Window Quota Accounting Engine."""
from __future__ import annotations

import copy
import unittest

import engine


class TestCrossWindowQuotaReference(unittest.TestCase):
    def test_01_bid110410_exact_canonical_acceptance_example(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j3", "start": 12, "end": 14, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 2, "1": 2})
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["reason"], "window_quota_exceeded")
        self.assertEqual(out["event_results"][1]["blocking_window"], 1)
        self.assertEqual(out["event_results"][1]["earliest_schedulable_ts"], 18)
        self.assertEqual(out["event_results"][2]["status"], "accepted")
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["total_used_units"], 2)
        self.assertEqual(out["groups"]["g1"]["windows"]["1"]["total_used_units"], 4)
        self.assertNotIn("j2", out["tasks"])

    def test_02_window_end_cancellation_frees_second_window(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1, "ts": 8},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j_blk", "start": 12, "end": 15, "units": 1, "ts": 9},
                {"event_id": "e3", "type": "cancel", "task_id": "j1", "ts": 10},
                {"event_id": "e4", "type": "schedule", "group_id": "g1", "task_id": "j_ok", "start": 12, "end": 15, "units": 1, "ts": 10},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][2]["status"], "accepted")
        self.assertEqual(out["event_results"][3]["status"], "accepted")
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 2})
        self.assertEqual(out["groups"]["g1"]["windows"]["1"]["total_used_units"], 3)

    def test_03_five_window_span_exact_conservation(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "long5", "start": 7, "end": 53, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(
            out["tasks"]["long5"]["per_window_usage"],
            {"0": 3, "1": 10, "2": 10, "3": 10, "4": 10, "5": 3},
        )
        self.assertEqual(out["tasks"]["long5"]["total_usage_units"], 46)

    def test_04_earliest_schedulable_multi_window_jump(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "w1", "start": 10, "end": 13, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "big", "start": 5, "end": 11, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["earliest_schedulable_ts"], 26)

    def test_05_unschedulable_duration_returns_none(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "imp", "start": 0, "end": 9, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][0]["status"], "rejected")
        self.assertIsNone(out["event_results"][0]["earliest_schedulable_ts"])

    def test_06_multi_group_concurrent_zero_contamination(self) -> None:
        payload = {
            "groups": {
                "a": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4},
                "b": {"window_sec": 10, "epoch_offset": 5, "limit_units": 4},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "a", "task_id": "ta", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "b", "task_id": "tb", "start": 8, "end": 12, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "a", "task_id": "ta2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e4", "type": "schedule", "group_id": "b", "task_id": "tb2", "start": 12, "end": 15, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][2]["status"], "rejected")
        self.assertEqual(out["event_results"][3]["status"], "rejected")
        self.assertEqual(out["tasks"]["ta"]["per_window_usage"], {"0": 2, "1": 2})
        self.assertEqual(out["tasks"]["tb"]["per_window_usage"], {"0": 4})

    def test_07_streaming_inflight_blocks_new_submit_in_next_window(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "r1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "r2", "ts": 110, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["blocking_window"], 1)
        self.assertEqual(out["event_results"][1]["earliest_schedulable_ts"], 120)

    def test_08_streaming_concurrent_headroom_check(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "a", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "b", "ts": 106, "units": 7},
                {"event_id": "e3", "type": "submit", "group_id": "t1", "task_id": "c", "ts": 106, "units": 6},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][2]["status"], "accepted")

    def test_09_midflight_resize_crystallizes_across_windows(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 300}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "resize", "task_id": "j1", "ts": 80, "new_units": 5},
                {"event_id": "e3", "type": "complete", "task_id": "j1", "ts": 140},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 40, "1": 240, "2": 100})

    def test_10_preempt_resume_paused_gap_zero_cost(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 45, "units": 2},
                {"event_id": "e2", "type": "preempt", "task_id": "j1", "ts": 75},
                {"event_id": "e3", "type": "resume", "task_id": "j1", "ts": 135},
                {"event_id": "e4", "type": "complete", "task_id": "j1", "ts": 195},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 30, "1": 30, "2": 90, "3": 30})
        self.assertEqual(out["tasks"]["j1"]["total_active_sec"], 90)

    def test_11_auto_preempt_ceiling_in_second_window(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "tick", "ts": 120},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(len(out["auto_preemptions"]), 1)
        self.assertEqual(out["auto_preemptions"][0]["ts"], 110)
        self.assertEqual(out["groups"]["t1"]["windows"]["1"]["overrun_units"], 0)
        self.assertEqual(out["groups"]["t1"]["windows"]["1"]["total_used_units"], 100)

    def test_12_auto_preempt_victim_priority_and_lifo(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "hi", "ts": 0, "units": 2, "priority": 5},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "lo_a", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e3", "type": "submit", "group_id": "t1", "task_id": "lo_b", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e4", "type": "tick", "ts": 60},
            ],
        }
        out = engine.run(payload)
        victims = [p["task_id"] for p in out["auto_preemptions"]]
        self.assertEqual(victims, ["lo_b", "lo_a", "hi"])
        self.assertEqual(out["groups"]["t1"]["windows"]["0"]["total_used_units"], 100)

    def test_13_auto_preempt_indivisible_floor_division(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 50, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "odd3", "ts": 0, "units": 3},
                {"event_id": "e2", "type": "tick", "ts": 30},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["auto_preemptions"][0]["ts"], 16)
        self.assertEqual(out["groups"]["t1"]["windows"]["0"]["total_used_units"], 48)

    def test_14_carryover_cap_cross_window_reduction(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "carryover_cap": 40}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 25, "units": 2},
                {"event_id": "e2", "type": "complete", "task_id": "j1", "ts": 90},
                {"event_id": "e3", "type": "query_window", "group_id": "t1", "ts": 95, "window_index": 1},
            ],
        }
        out = engine.run(payload)
        # W0 used 70 -> unused 30 -> carryover_in(1)=30 -> eff=130; W1 used 60 -> rem=70
        self.assertEqual(out["queries"][0]["carryover_in"], 30)
        self.assertEqual(out["queries"][0]["effective_limit"], 130)
        self.assertEqual(out["queries"][0]["remaining_units"], 70)

    def test_15_late_terminal_complete_retracts_phantom_w1(self) -> None:
        payload = {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 3},
                {"event_id": "e2", "type": "query_window", "group_id": "t1", "ts": 95, "window_index": 1},
                {"event_id": "e3", "type": "complete", "task_id": "j1", "ts": 55},
                {"event_id": "e4", "type": "query_window", "group_id": "t1", "ts": 95, "window_index": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["queries"][0]["inflight_units"], 105)
        self.assertEqual(out["queries"][1]["total_used_units"], 0)
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 45})

    def test_16_idempotent_duplicate_event_ids(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10}},
            "events": [
                {"event_id": "dup1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 8, "end": 12, "units": 1},
                {"event_id": "dup1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 8, "end": 12, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][0]["status"], "accepted")
        self.assertEqual(out["event_results"][1]["status"], "duplicate")
        self.assertEqual(out["groups"]["g1"]["total_committed_units"], 4)

    def test_17_exact_reset_boundary_half_open(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 0, "end": 10, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "b", "start": 10, "end": 20, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["a"]["per_window_usage"], {"0": 10})
        self.assertEqual(out["tasks"]["b"]["per_window_usage"], {"1": 10})

    def test_18_zero_duration_and_zero_unit_tasks(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "z", "start": 10, "end": 10, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "u0", "ts": 15, "units": 0},
                {"event_id": "e3", "type": "complete", "task_id": "u0", "ts": 35},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["z"]["per_window_usage"], {})
        self.assertEqual(out["tasks"]["u0"]["total_active_sec"], 20)
        self.assertEqual(out["tasks"]["u0"]["total_usage_units"], 0)

    def test_19_negative_window_and_large_unix_timestamp(self) -> None:
        payload = {
            "groups": {
                "neg": {"window_sec": 20, "epoch_offset": 100, "limit_units": 30},
                "unix": {"window_sec": 60, "epoch_offset": 1700000000, "limit_units": 100},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "neg", "task_id": "n1", "start": 90, "end": 110, "units": 2},
                {"event_id": "e2", "type": "schedule", "group_id": "unix", "task_id": "u1", "start": 1700000040, "end": 1700000090, "units": 2},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["n1"]["per_window_usage"], {"-1": 20, "0": 20})
        self.assertEqual(out["tasks"]["u1"]["per_window_usage"], {"0": 40, "1": 60})

    def test_20_strict_determinism(self) -> None:
        payload = {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j3", "start": 12, "end": 14, "units": 1},
            ],
        }
        self.assertEqual(engine.run(copy.deepcopy(payload)), engine.run(copy.deepcopy(payload)))


if __name__ == "__main__":
    unittest.main()
