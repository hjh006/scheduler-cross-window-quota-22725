#!/usr/bin/env python3
"""8 single-window baseline quota accounting & admission tests (must PASS on starter and solution)."""
from __future__ import annotations

import json
import unittest
from pathlib import Path

import engine


class TestSingleWindowQuotaBaseline(unittest.TestCase):
    def test_01_single_window_schedule_accept_and_reject_no_leak(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 0, "end": 4, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 5, "end": 7, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["status"], "ok")
        self.assertEqual(out["event_results"][0]["status"], "accepted")
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["reason"], "window_quota_exceeded")
        self.assertEqual(out["event_results"][1]["blocking_window"], 0)
        self.assertEqual(out["event_results"][1]["earliest_schedulable_ts"], 10)
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["committed_units"], 4)
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["remaining_units"], 0)
        self.assertNotIn("j2", out["tasks"])

    def test_02_single_window_schedule_cancel_releases_tail(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 1, "end": 5, "units": 1},
                {"event_id": "e2", "type": "cancel", "task_id": "j1", "ts": 3},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 5, "end": 7, "units": 1},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][1]["status"], "accepted")
        self.assertEqual(out["event_results"][2]["status"], "accepted")
        self.assertEqual(out["tasks"]["j1"]["total_usage_units"], 2)
        self.assertEqual(out["tasks"]["j2"]["total_usage_units"], 2)
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["committed_units"], 4)

    def test_03_single_window_streaming_submit_and_complete(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "j1", "ts": 10, "units": 2},
                {"event_id": "e2", "type": "complete", "task_id": "j1", "ts": 40},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["j1"]["total_usage_units"], 60)
        self.assertEqual(out["tasks"]["j1"]["per_window_usage"], {"0": 60})
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["remaining_units"], 40)

    def test_04_single_window_concurrency_limit_enforced(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 500, "max_concurrent_units": 5},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "a", "ts": 5, "units": 3},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "b", "ts": 10, "units": 3},
                {"event_id": "e3", "type": "complete", "task_id": "a", "ts": 20},
                {"event_id": "e4", "type": "submit", "group_id": "g1", "task_id": "b", "ts": 25, "units": 3},
                {"event_id": "e5", "type": "complete", "task_id": "b", "ts": 35},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][1]["reason"], "concurrency_limit_exceeded")
        self.assertEqual(out["event_results"][3]["status"], "accepted")
        self.assertEqual(out["groups"]["g1"]["total_committed_units"], 75)

    def test_05_single_window_midflight_resize(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "j1", "ts": 10, "units": 2},
                {"event_id": "e2", "type": "resize", "task_id": "j1", "ts": 25, "new_units": 4},
                {"event_id": "e3", "type": "complete", "task_id": "j1", "ts": 40},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["j1"]["total_usage_units"], 90)
        self.assertEqual(out["tasks"]["j1"]["segments"], [[10, 25, 2], [25, 40, 4]])
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["committed_units"], 90)

    def test_06_single_window_preempt_and_resume(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "j1", "ts": 5, "units": 2},
                {"event_id": "e2", "type": "preempt", "task_id": "j1", "ts": 15},
                {"event_id": "e3", "type": "resume", "task_id": "j1", "ts": 35},
                {"event_id": "e4", "type": "complete", "task_id": "j1", "ts": 50},
            ],
        }
        out = engine.run(payload)
        self.assertEqual(out["tasks"]["j1"]["total_active_sec"], 25)
        self.assertEqual(out["tasks"]["j1"]["total_usage_units"], 50)
        self.assertEqual(out["groups"]["g1"]["windows"]["0"]["committed_units"], 50)

    def test_07_single_window_queries_and_two_groups_isolation(self) -> None:
        payload = {
            "groups": {
                "g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200},
                "g2": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100},
            },
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "g1", "task_id": "j1", "ts": 10, "units": 3},
                {"event_id": "e2", "type": "schedule", "group_id": "g2", "task_id": "j2", "start": 10, "end": 25, "units": 2},
                {"event_id": "e3", "type": "query_window", "group_id": "g1", "ts": 20},
                {"event_id": "e4", "type": "cancel", "task_id": "j1", "ts": 30},
                {"event_id": "e5", "type": "query_group", "group_id": "g1", "ts": 40},
            ],
        }
        out = engine.run(payload)
        qw, qg = out["queries"]
        self.assertEqual(qw["inflight_units"], 30)
        self.assertEqual(qw["committed_units"], 0)
        self.assertEqual(qg["total_committed_units"], 60)
        self.assertEqual(qg["total_inflight_units"], 0)
        self.assertEqual(out["groups"]["g2"]["windows"]["0"]["committed_units"], 30)

    def test_08_sample_json_smoke_and_schema(self) -> None:
        sample_path = Path(__file__).resolve().parent / "sample.json"
        payload = json.loads(sample_path.read_text(encoding="utf-8"))
        out = engine.run(payload)
        for key in ("status", "final_ts", "event_results", "auto_preemptions", "queries", "groups", "tasks"):
            self.assertIn(key, out)
        self.assertEqual(out["status"], "ok")
        self.assertEqual(out["event_results"][0]["status"], "accepted")
        self.assertEqual(out["event_results"][1]["status"], "rejected")
        self.assertEqual(out["event_results"][2]["status"], "accepted")
        self.assertEqual(out["queries"][0]["total_used_units"], 4)
        self.assertEqual(out["queries"][0]["remaining_units"], 0)


if __name__ == "__main__":
    unittest.main()
