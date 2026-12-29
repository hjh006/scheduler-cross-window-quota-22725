#!/usr/bin/env python3
"""44 Hidden Evaluation Scenarios for Order #22725 / Bid #110410 (Cross-Window Quota Accounting).

Categories:
  - core (20): Canonical Bid #110410 [8,12)/[12,15)/[12,14), window-end cancellation,
               multi-window splitting, earliest_schedulable_ts, multi-group isolation,
               streaming in-flight admission, resize/preempt/resume/cancel, auto-preempt,
               carryover, late terminal retraction, event_id idempotency.
  - edge (18): Exact reset boundaries, zero-duration & zero-unit tasks, concurrency jumps,
               carryover downstream protection, indivisible floor division, negative windows,
               large Unix epochs, malformed event guards, 6-group/10-window stress conservation.
  - legacy (6): Single-window and empty-stream regression baselines.
"""
from __future__ import annotations

from typing import Any, Dict, List


def _make_stress_workload() -> Dict[str, Any]:
    groups = {
        "g_sched_a": {"window_sec": 10, "epoch_offset": 0, "limit_units": 6, "max_concurrent_units": 3},
        "g_sched_b": {"window_sec": 12, "epoch_offset": 3, "limit_units": 8, "carryover_cap": 4},
        "g_stream_c": {"window_sec": 20, "epoch_offset": 0, "limit_units": 50, "max_concurrent_units": 6},
        "g_auto_d": {"window_sec": 15, "epoch_offset": 5, "limit_units": 30, "exhaustion_policy": "auto_preempt"},
        "g_carry_e": {"window_sec": 10, "epoch_offset": 0, "limit_units": 20, "carryover_cap": 10},
        "g_mix_f": {"window_sec": 10, "epoch_offset": 0, "limit_units": 12, "max_concurrent_units": 4},
    }
    events: List[Dict[str, Any]] = [
        # g_sched_a: overlapping cross-window schedules + rejections + window-end cancel
        {"event_id": "s01", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa1", "start": 7, "end": 14, "units": 1},
        {"event_id": "s02", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa2", "start": 8, "end": 13, "units": 1},
        {"event_id": "s03", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa3", "start": 12, "end": 18, "units": 1},
        {"event_id": "s04", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa4", "start": 10, "end": 15, "units": 2},
        # g_sched_b: offset epoch + carryover
        {"event_id": "s05", "type": "schedule", "group_id": "g_sched_b", "task_id": "sb1", "start": 11, "end": 19, "units": 1},
        {"event_id": "s06", "type": "schedule", "group_id": "g_sched_b", "task_id": "sb2", "start": 16, "end": 26, "units": 1},
        # g_stream_c: streaming cross-window + resize + preempt/resume
        {"event_id": "s07", "type": "submit", "group_id": "g_stream_c", "task_id": "sc1", "ts": 12, "units": 3},
        {"event_id": "s08", "type": "submit", "group_id": "g_stream_c", "task_id": "sc2", "ts": 15, "units": 2},
        # g_auto_d: auto_preempt with priorities
        {"event_id": "s09", "type": "submit", "group_id": "g_auto_d", "task_id": "sd_low", "ts": 15, "units": 2, "priority": 1},
        {"event_id": "s10", "type": "submit", "group_id": "g_auto_d", "task_id": "sd_hi", "ts": 16, "units": 2, "priority": 5},
        # g_carry_e: cross-window + carryover
        {"event_id": "s11", "type": "submit", "group_id": "g_carry_e", "task_id": "se1", "ts": 17, "units": 2},
        # g_mix_f: mixed schedule + streaming
        {"event_id": "s12", "type": "schedule", "group_id": "g_mix_f", "task_id": "sf_sched", "start": 18, "end": 25, "units": 1},
        {"event_id": "s13", "type": "submit", "group_id": "g_mix_f", "task_id": "sf_run", "ts": 18, "units": 2},
        # Cancel sa1 mid-stream (window-end) at ts=10 (late cancel of [7,14)) -> releases [10,14)
        {"event_id": "s14", "type": "cancel", "task_id": "sa1", "ts": 10},
        # Duplicate delivery of s14
        {"event_id": "s14", "type": "cancel", "task_id": "sa1", "ts": 10},
        # Advance to ts=25
        {"event_id": "s15", "type": "query_window", "group_id": "g_stream_c", "ts": 25, "window_index": 1},
        {"event_id": "s16", "type": "resize", "task_id": "sc1", "ts": 25, "new_units": 4},
        {"event_id": "s17", "type": "preempt", "task_id": "sc2", "ts": 26},
        {"event_id": "s18", "type": "query_group", "group_id": "g_auto_d", "ts": 32},
        # Late complete of se1 at ts=22 (when clock is already 32!)
        {"event_id": "s19", "type": "complete", "task_id": "se1", "ts": 22},
        {"event_id": "s20", "type": "query_window", "group_id": "g_carry_e", "ts": 35, "window_index": 2},
        # Schedule after retraction in g_carry_e
        {"event_id": "s21", "type": "schedule", "group_id": "g_carry_e", "task_id": "se2", "start": 35, "end": 48, "units": 2},
        # Resume sc2 in window 2 (t=45)
        {"event_id": "s22", "type": "resume", "task_id": "sc2", "ts": 45},
        {"event_id": "s23", "type": "complete", "task_id": "sc1", "ts": 52},
        {"event_id": "s24", "type": "cancel", "task_id": "sf_run", "ts": 55},
        # More multi-window schedules across windows 5..9
        {"event_id": "s25", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa5", "start": 56, "end": 65, "units": 1},
        {"event_id": "s26", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa6", "start": 62, "end": 70, "units": 1},
        {"event_id": "s27", "type": "schedule", "group_id": "g_sched_a", "task_id": "sa7", "start": 62, "end": 64, "units": 1},
        {"event_id": "s28", "type": "resume", "task_id": "sd_hi", "ts": 65},
        {"event_id": "s29", "type": "complete", "task_id": "sc2", "ts": 78},
        {"event_id": "s30", "type": "schedule", "group_id": "g_sched_b", "task_id": "sb3", "start": 80, "end": 95, "units": 1},
        {"event_id": "s31", "type": "complete", "task_id": "sd_hi", "ts": 92},
        {"event_id": "s32", "type": "checkpoint", "ts": 100},
        {"event_id": "s33", "type": "query_group", "group_id": "g_sched_a", "ts": 100},
        {"event_id": "s34", "type": "query_group", "group_id": "g_stream_c", "ts": 100},
    ]
    return {"initial_ts": 0, "groups": groups, "events": events}


CASES: List[Dict[str, Any]] = [
    # =========================================================================
    # CORE CASES (20) — weight 0.55
    # =========================================================================
    {
        "id": "core_01_bid110410_canonical_w10_lim4_8_12_12_15_12_14",
        "category": "core",
        "bug_class": "cross_window",
        "description": "Exact Bid #110410 canonical case: W=10, limit=4, [8,12) splits 2+2, [12,15) rejected by W1 (est=18), [12,14) accepted.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "j3", "start": 12, "end": 14, "units": 1},
                {"event_id": "e4", "type": "query_window", "group_id": "g1", "ts": 14, "window_index": 0},
                {"event_id": "e5", "type": "query_window", "group_id": "g1", "ts": 14, "window_index": 1},
            ],
        },
    },
    {
        "id": "core_02_window_end_cancellation_frees_second_window",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Window-end cancellation (窗口末端取消): [8,12) blocks [12,15) in W1 before cancel; cancel at ts=10 keeps 2 in W0 and frees 2 in W1 so [12,15) succeeds.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "j1", "start": 8, "end": 12, "units": 1, "ts": 8},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "j_pre", "start": 12, "end": 15, "units": 1, "ts": 9},
                {"event_id": "e3", "type": "cancel", "task_id": "j1", "ts": 10},
                {"event_id": "e4", "type": "schedule", "group_id": "g1", "task_id": "j_post", "start": 12, "end": 15, "units": 1, "ts": 10},
                {"event_id": "e5", "type": "query_group", "group_id": "g1", "ts": 15},
            ],
        },
    },
    {
        "id": "core_03_schedule_spanning_five_windows_exact_split",
        "category": "core",
        "bug_class": "cross_window",
        "description": "Long scheduled job [7,53) spans 6 windows (W0..W5) with exact half-open splits and blocks W5 overload.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "long5", "start": 7, "end": 53, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "w5_over", "start": 53, "end": 61, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "w5_fit", "start": 53, "end": 60, "units": 1},
            ],
        },
    },
    {
        "id": "core_04_schedule_earliest_ts_multi_window_bridge_jump",
        "category": "core",
        "bug_class": "rejection_and_est",
        "description": "Multi-window jump for earliest_schedulable_ts: W=10, lim=4, W1 has 3 used, dur=6 at start=5 jumps 5->6->19->26.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "fill_w1", "start": 10, "end": 13, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "dur6", "start": 5, "end": 11, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "dur6_ok", "start": 26, "end": 32, "units": 1},
            ],
        },
    },
    {
        "id": "core_05_schedule_unschedulable_returns_null_earliest",
        "category": "core",
        "bug_class": "rejection_and_est",
        "description": "Interval duration exceeding 2*limit_units (dur=9 with W=10, lim=4) is rejected with earliest_schedulable_ts=None.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "too_long", "start": 0, "end": 9, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "max_bridge", "start": 6, "end": 14, "units": 1},
            ],
        },
    },
    {
        "id": "core_06_schedule_rejected_request_zero_quota_leak_chain",
        "category": "core",
        "bug_class": "rejection_and_est",
        "description": "Multiple consecutive rejected requests must leak ZERO quota before exact-fit interval succeeds (拒绝后仍占额度).",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "base", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "rej1", "start": 12, "end": 15, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "rej2", "start": 13, "end": 17, "units": 1},
                {"event_id": "e4", "type": "schedule", "group_id": "g1", "task_id": "rej3", "start": 11, "end": 14, "units": 2},
                {"event_id": "e5", "type": "schedule", "group_id": "g1", "task_id": "exact_ok", "start": 12, "end": 14, "units": 1},
            ],
        },
    },
    {
        "id": "core_07_concurrent_multi_group_scheduling_no_contamination",
        "category": "core",
        "bug_class": "multi_group",
        "description": "Concurrent multi-group scheduling (不同组同时排程) with heterogeneous windows & offsets proves zero cross-group contamination (不同组串账).",
        "workload": {
            "groups": {
                "grp_a": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4},
                "grp_b": {"window_sec": 10, "epoch_offset": 5, "limit_units": 4},
                "grp_c": {"window_sec": 15, "epoch_offset": 0, "limit_units": 6, "max_concurrent_units": 2},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "grp_a", "task_id": "a1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "grp_b", "task_id": "b1", "start": 8, "end": 12, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "grp_c", "task_id": "c1", "start": 12, "end": 18, "units": 2},
                {"event_id": "e4", "type": "schedule", "group_id": "grp_a", "task_id": "a2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e5", "type": "schedule", "group_id": "grp_b", "task_id": "b2", "start": 12, "end": 15, "units": 1},
                {"event_id": "e6", "type": "schedule", "group_id": "grp_b", "task_id": "b3", "start": 15, "end": 19, "units": 1},
                {"event_id": "e7", "type": "schedule", "group_id": "grp_c", "task_id": "c2", "start": 15, "end": 19, "units": 1},
                {"event_id": "e8", "type": "query_group", "group_id": "grp_a", "ts": 19},
                {"event_id": "e9", "type": "query_group", "group_id": "grp_b", "ts": 19},
                {"event_id": "e10", "type": "query_group", "group_id": "grp_c", "ts": 19},
            ],
        },
    },
    {
        "id": "core_08_streaming_five_window_long_running_task",
        "category": "core",
        "bug_class": "cross_window",
        "description": "Long-running streaming task [45,315) at units=2 spans 6 windows W0..W5 with exact integer split.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "long_run", "ts": 45, "units": 2},
                {"event_id": "e2", "type": "query_window", "group_id": "t1", "ts": 150, "window_index": 2},
                {"event_id": "e3", "type": "complete", "task_id": "long_run", "ts": 315},
            ],
        },
    },
    {
        "id": "core_09_streaming_admission_blocked_in_w1_by_inflight_from_w0",
        "category": "core",
        "bug_class": "cross_window",
        "description": "Running task started in W0 exhausts W1 in-flight before completing; new submit in W1 is rejected.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "long1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "new_w1", "ts": 110, "units": 1},
                {"event_id": "e3", "type": "complete", "task_id": "long1", "ts": 115},
            ],
        },
    },
    {
        "id": "core_10_streaming_admission_concurrent_headroom_exact",
        "category": "core",
        "bug_class": "rejection_and_est",
        "description": "Active cross-window task (units=2) consumes 92/100 in W1 (rem=8): units=7 rejected (2+7>8), units=6 accepted (2+6<=8).",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "a", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "b_rej", "ts": 106, "units": 7},
                {"event_id": "e3", "type": "submit", "group_id": "t1", "task_id": "c_ok", "ts": 106, "units": 6},
                {"event_id": "e4", "type": "complete", "task_id": "a", "ts": 107},
                {"event_id": "e5", "type": "complete", "task_id": "c_ok", "ts": 107},
            ],
        },
    },
    {
        "id": "core_11_streaming_midflight_resize_up_across_boundary",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Mid-flight resize up in W1 crystallizes old rate across W0+W1 and bills new rate across W1+W2.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 300}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "resize", "task_id": "j1", "ts": 80, "new_units": 5},
                {"event_id": "e3", "type": "complete", "task_id": "j1", "ts": 140},
            ],
        },
    },
    {
        "id": "core_12_streaming_midflight_resize_up_rejected_by_inflight_quota",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Upward resize in W1 rejected due to task's own cross-window in-flight usage; task keeps running at old rate.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "resize", "task_id": "j1", "ts": 108, "new_units": 5},
                {"event_id": "e3", "type": "resize", "task_id": "j1", "ts": 109, "new_units": 1},
                {"event_id": "e4", "type": "complete", "task_id": "j1", "ts": 115},
            ],
        },
    },
    {
        "id": "core_13_scheduled_task_midflight_resize_across_windows",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Scheduled [8,22) resized at ts=12 to units=2 (accepted), then excessive resize to units=5 rejected atomically.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 20}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 8, "end": 22, "units": 1},
                {"event_id": "e2", "type": "resize", "task_id": "s1", "ts": 12, "new_units": 2},
                {"event_id": "e3", "type": "resize", "task_id": "s1", "ts": 15, "new_units": 5},
                {"event_id": "e4", "type": "query_group", "group_id": "g1", "ts": 22},
            ],
        },
    },
    {
        "id": "core_14_preempt_and_resume_spanning_three_windows",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Preempt in W1, paused gap crossing W1->W2 reset incurs 0 usage, resume in W2, complete in W3.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 45, "units": 2},
                {"event_id": "e2", "type": "preempt", "task_id": "j1", "ts": 75},
                {"event_id": "e3", "type": "resume", "task_id": "j1", "ts": 135},
                {"event_id": "e4", "type": "complete", "task_id": "j1", "ts": 195},
            ],
        },
    },
    {
        "id": "core_15_cancel_streaming_after_crossing_two_resets_zero_leak",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Streaming task crosses 2 resets and cancels in W2 with zero in-flight/concurrency leak.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200, "max_concurrent_units": 4}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 3},
                {"event_id": "e2", "type": "cancel", "task_id": "j1", "ts": 140},
                {"event_id": "e3", "type": "submit", "group_id": "t1", "task_id": "j2", "ts": 145, "units": 4},
                {"event_id": "e4", "type": "complete", "task_id": "j2", "ts": 155},
            ],
        },
    },
    {
        "id": "core_16_auto_preempt_hits_ceiling_in_second_window",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "auto_preempt enforces exact W1 ceiling timestamp t_hit=110 with 0 overrun across W0->W1.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "tick", "ts": 120},
                {"event_id": "e3", "type": "query_window", "group_id": "t1", "ts": 120, "window_index": 1},
            ],
        },
    },
    {
        "id": "core_17_auto_preempt_priority_lifo_taskid_victim_order",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Deterministic auto_preempt victim selection (priority ASC, last_start_ts DESC, task_id DESC) with survivor utilizing remaining slack.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "hi_old", "ts": 0, "units": 2, "priority": 5},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "low_a", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e3", "type": "submit", "group_id": "t1", "task_id": "low_b", "ts": 0, "units": 2, "priority": 1},
                {"event_id": "e4", "type": "checkpoint", "ts": 60},
            ],
        },
    },
    {
        "id": "core_18_carryover_cap_cross_window_interaction",
        "category": "core",
        "bug_class": "lifecycle_and_carryover",
        "description": "Cross-window task in W0->W1 properly reduces W0 unused slack before computing carryover_in(W1).",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "carryover_cap": 40}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 25, "units": 2},
                {"event_id": "e2", "type": "complete", "task_id": "j1", "ts": 90},
                {"event_id": "e3", "type": "query_window", "group_id": "t1", "ts": 95, "window_index": 1},
                {"event_id": "e4", "type": "schedule", "group_id": "t1", "task_id": "j2", "start": 95, "end": 110, "units": 5},
                {"event_id": "e5", "type": "schedule", "group_id": "t1", "task_id": "j3", "start": 95, "end": 109, "units": 5},
            ],
        },
    },
    {
        "id": "core_19_late_terminal_complete_retracts_phantom_w1_usage",
        "category": "core",
        "bug_class": "idempotency_and_late",
        "description": "Late complete(ts=55) arriving when clock=95 retracts all phantom W1 usage so new submit in W1 succeeds.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 3},
                {"event_id": "e2", "type": "query_window", "group_id": "t1", "ts": 95, "window_index": 1},
                {"event_id": "e3", "type": "complete", "task_id": "j1", "ts": 55},
                {"event_id": "e4", "type": "query_window", "group_id": "t1", "ts": 95, "window_index": 1},
                {"event_id": "e5", "type": "submit", "group_id": "t1", "task_id": "j2", "ts": 95, "units": 10},
                {"event_id": "e6", "type": "complete", "task_id": "j2", "ts": 105},
            ],
        },
    },
    {
        "id": "core_20_idempotent_duplicate_event_ids_schedule_and_streaming",
        "category": "core",
        "bug_class": "idempotency_and_late",
        "description": "Repeated event_ids across schedule, submit, resize, preempt, resume, complete, cancel are idempotently ignored.",
        "workload": {
            "groups": {"g1": {"window_sec": 20, "epoch_offset": 0, "limit_units": 50}},
            "events": [
                {"event_id": "d1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 15, "end": 25, "units": 1},
                {"event_id": "d1", "type": "schedule", "group_id": "g1", "task_id": "s1", "start": 15, "end": 25, "units": 1},
                {"event_id": "d2", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 16, "units": 2},
                {"event_id": "d2", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 16, "units": 2},
                {"event_id": "d3", "type": "resize", "task_id": "r1", "ts": 22, "new_units": 3},
                {"event_id": "d3", "type": "resize", "task_id": "r1", "ts": 22, "new_units": 3},
                {"event_id": "d4", "type": "preempt", "task_id": "r1", "ts": 26},
                {"event_id": "d4", "type": "preempt", "task_id": "r1", "ts": 26},
                {"event_id": "d5", "type": "resume", "task_id": "r1", "ts": 30},
                {"event_id": "d5", "type": "resume", "task_id": "r1", "ts": 30},
                {"event_id": "d6", "type": "complete", "task_id": "r1", "ts": 34},
                {"event_id": "d6", "type": "complete", "task_id": "r1", "ts": 34},
            ],
        },
    },

    # =========================================================================
    # EDGE CASES (18) — weight 0.35
    # =========================================================================
    {
        "id": "edge_01_exact_boundary_end_equals_reset",
        "category": "edge",
        "bug_class": "cross_window",
        "description": "Half-open boundary precision: [0,10) stays 100% in W0 and [10,20) stays 100% in W1.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "w0_full", "start": 0, "end": 10, "units": 1},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "w1_full", "ts": 10, "units": 1},
                {"event_id": "e3", "type": "complete", "task_id": "w1_full", "ts": 20},
                {"event_id": "e4", "type": "query_window", "group_id": "g1", "ts": 20, "window_index": 2},
            ],
        },
    },
    {
        "id": "edge_02_exact_boundary_cancel_before_start_and_at_end",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Cancelling scheduled [8,12) before start (ts=5) frees 100% of quota; cancelling at end (ts=12) is rejected as already_terminal.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 8, "end": 12, "units": 1, "ts": 4},
                {"event_id": "e2", "type": "cancel", "task_id": "a", "ts": 5},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "b", "start": 8, "end": 12, "units": 1, "ts": 6},
                {"event_id": "e4", "type": "cancel", "task_id": "b", "ts": 12},
            ],
        },
    },
    {
        "id": "edge_03_exact_boundary_resize_on_reset",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Resize occurring at exact reset boundary ts=60 cleanly separates W0 (old rate) and W1 (new rate).",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 30, "units": 2},
                {"event_id": "e2", "type": "resize", "task_id": "j1", "ts": 60, "new_units": 5},
                {"event_id": "e3", "type": "complete", "task_id": "j1", "ts": 90},
            ],
        },
    },
    {
        "id": "edge_04_exact_boundary_preempt_and_resume_on_resets",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Preempt at ts=60 and resume at ts=120 leaves W1 completely untouched (0 usage).",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 0, "units": 2},
                {"event_id": "e2", "type": "preempt", "task_id": "j1", "ts": 60},
                {"event_id": "e3", "type": "resume", "task_id": "j1", "ts": 120},
                {"event_id": "e4", "type": "complete", "task_id": "j1", "ts": 180},
                {"event_id": "e5", "type": "query_window", "group_id": "t1", "ts": 180, "window_index": 1},
            ],
        },
    },
    {
        "id": "edge_05_zero_duration_schedule_and_streaming",
        "category": "edge",
        "bug_class": "idempotency_and_late",
        "description": "Zero-duration scheduled [10,10) and streaming submit+complete at ts=20 record 0 usage and empty per_window_usage.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4, "max_concurrent_units": 2}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "z_sched", "start": 10, "end": 10, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "g1", "task_id": "z_run", "ts": 20, "units": 2},
                {"event_id": "e3", "type": "complete", "task_id": "z_run", "ts": 20},
                {"event_id": "e4", "type": "query_group", "group_id": "g1", "ts": 20},
            ],
        },
    },
    {
        "id": "edge_06_zero_unit_task_across_windows_and_auto_preempt",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Zero-unit task spanning 3 windows consumes 0 quota and is never auto-preempted when sibling exhausts quota.",
        "workload": {
            "groups": {"t1": {"window_sec": 20, "epoch_offset": 0, "limit_units": 20, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "idle_watcher", "ts": 5, "units": 0, "priority": 0},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "worker", "ts": 5, "units": 2, "priority": 5},
                {"event_id": "e3", "type": "tick", "ts": 50},
                {"event_id": "e4", "type": "complete", "task_id": "idle_watcher", "ts": 55},
            ],
        },
    },
    {
        "id": "edge_07_schedule_concurrency_cap_earliest_ts_jump",
        "category": "edge",
        "bug_class": "rejection_and_est",
        "description": "Concurrency cap violation on scheduled interval jumps cleanly to earliest_schedulable_ts=14.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 20, "max_concurrent_units": 2}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "busy", "start": 8, "end": 14, "units": 2},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "waiter", "start": 10, "end": 13, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "waiter_ok", "start": 14, "end": 17, "units": 1},
            ],
        },
    },
    {
        "id": "edge_08_carryover_cap_downstream_protection_on_schedule",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Schedule in W0 that would drain carryover relied upon by already-booked W1 is rejected with blocking_window=1.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 4, "carryover_cap": 4}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "g1", "task_id": "w1_heavy", "start": 10, "end": 16, "units": 1, "ts": 0},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "w0_steal", "start": 0, "end": 3, "units": 1, "ts": 0},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "w0_safe", "start": 0, "end": 2, "units": 1, "ts": 0},
            ],
        },
    },
    {
        "id": "edge_09_carryover_multi_window_saturation_and_drain",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Carryover accumulates across idle windows up to carryover_cap=50, then drains cleanly to 0.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 30, "carryover_cap": 50}},
            "events": [
                {"event_id": "e1", "type": "query_window", "group_id": "g1", "ts": 55, "window_index": 5},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "burst", "start": 50, "end": 60, "units": 8, "ts": 55},
                {"event_id": "e3", "type": "query_window", "group_id": "g1", "ts": 65, "window_index": 6},
            ],
        },
    },
    {
        "id": "edge_10_auto_preempt_exact_completion_at_exhaustion_no_false_preempt",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Task completing at exact exhaustion timestamp ts=50 triggers zero spurious auto_preemptions.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "exact", "ts": 0, "units": 2},
                {"event_id": "e2", "type": "complete", "task_id": "exact", "ts": 50},
            ],
        },
    },
    {
        "id": "edge_11_auto_preempt_exact_exhaustion_at_window_reset",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Task reaching remaining=0 right at reset boundary ts=60 continues seamlessly into W1 without false preemption.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 120, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "steady", "ts": 0, "units": 2},
                {"event_id": "e2", "type": "tick", "ts": 100},
                {"event_id": "e3", "type": "complete", "task_id": "steady", "ts": 110},
            ],
        },
    },
    {
        "id": "edge_12_auto_preempt_indivisible_remainder_floor_division",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Indivisible budget (limit=50, units=3) preempts at integer floor t=16 (48<=50), never t=17 (51>50).",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 50, "exhaustion_policy": "auto_preempt"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "odd3", "ts": 0, "units": 3},
                {"event_id": "e2", "type": "tick", "ts": 40},
            ],
        },
    },
    {
        "id": "edge_13_late_terminal_cancel_mid_w1_and_invalid_before_resize",
        "category": "edge",
        "bug_class": "idempotency_and_late",
        "description": "Late terminal timestamp before last resize is rejected; valid late cancel retracts W2 while retaining W0+W1.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 300}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "j1", "ts": 40, "units": 2},
                {"event_id": "e2", "type": "resize", "task_id": "j1", "ts": 70, "new_units": 4},
                {"event_id": "e3", "type": "tick", "ts": 150},
                {"event_id": "e4", "type": "complete", "task_id": "j1", "ts": 65},
                {"event_id": "e5", "type": "cancel", "task_id": "j1", "ts": 85},
                {"event_id": "e6", "type": "query_group", "group_id": "t1", "ts": 150},
            ],
        },
    },
    {
        "id": "edge_14_min_admission_sec_capped_at_window_end",
        "category": "edge",
        "bug_class": "rejection_and_est",
        "description": "min_admission_sec=10 at ts=58 (2s before reset) caps horizon to 2s; rejected ts=52 jumps to exact earliest_schedulable_ts=58.",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "t1", "task_id": "used", "start": 0, "end": 45, "units": 2},
                {"event_id": "e2", "type": "submit", "group_id": "t1", "task_id": "rej52", "ts": 52, "units": 5, "min_admission_sec": 10},
                {"event_id": "e3", "type": "submit", "group_id": "t1", "task_id": "ok58", "ts": 58, "units": 5, "min_admission_sec": 10},
                {"event_id": "e4", "type": "complete", "task_id": "ok58", "ts": 60},
            ],
        },
    },
    {
        "id": "edge_15_nonzero_epoch_negative_window_and_large_unix_ts",
        "category": "edge",
        "bug_class": "cross_window",
        "description": "Handles negative window index (-1 crossing into 0) and large Unix epoch timestamps (1700000000+) cleanly.",
        "workload": {
            "groups": {
                "neg": {"window_sec": 20, "epoch_offset": 100, "limit_units": 30},
                "unix": {"window_sec": 60, "epoch_offset": 1700000000, "limit_units": 100, "carryover_cap": 20},
            },
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "neg", "task_id": "n1", "start": 90, "end": 110, "units": 2},
                {"event_id": "e2", "type": "schedule", "group_id": "unix", "task_id": "u1", "start": 1700000040, "end": 1700000090, "units": 2},
                {"event_id": "e3", "type": "schedule", "group_id": "unix", "task_id": "u2", "start": 1700000090, "end": 1700000120, "units": 2},
            ],
        },
    },
    {
        "id": "edge_16_report_policy_overrun_no_negative_carryover",
        "category": "edge",
        "bug_class": "lifecycle_and_carryover",
        "description": "Overrun under report policy yields carryover_in=0 in the next window (no negative quota debt).",
        "workload": {
            "groups": {"t1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100, "carryover_cap": 40, "exhaustion_policy": "report"}},
            "events": [
                {"event_id": "e1", "type": "submit", "group_id": "t1", "task_id": "over", "ts": 0, "units": 3},
                {"event_id": "e2", "type": "complete", "task_id": "over", "ts": 70},
                {"event_id": "e3", "type": "query_window", "group_id": "t1", "ts": 75, "window_index": 0},
                {"event_id": "e4", "type": "query_window", "group_id": "t1", "ts": 75, "window_index": 1},
            ],
        },
    },
    {
        "id": "edge_17_invalid_events_out_of_order_and_already_terminal",
        "category": "edge",
        "bug_class": "idempotency_and_late",
        "description": "Invalid/malformed/out-of-order/duplicate-terminal events are cleanly rejected with zero ledger corruption.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 10}},
            "events": [
                {"event_id": "e1", "type": "schedule", "group_id": "missing", "task_id": "x1", "start": 0, "end": 5, "units": 1},
                {"event_id": "e2", "type": "schedule", "group_id": "g1", "task_id": "x2", "start": 5, "end": 2, "units": 1},
                {"event_id": "e3", "type": "schedule", "group_id": "g1", "task_id": "x3", "start": 0, "end": 5, "units": -1},
                {"event_id": "e4", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 10, "units": 2},
                {"event_id": "e5", "type": "submit", "group_id": "g1", "task_id": "r1", "ts": 10, "units": 2},
                {"event_id": "e6", "type": "submit", "group_id": "g1", "task_id": "old", "ts": 5, "units": 1},
                {"event_id": "e7", "type": "complete", "task_id": "r1", "ts": 12},
                {"event_id": "e8", "type": "complete", "task_id": "r1", "ts": 13},
                {"event_id": "e9", "type": "resize", "task_id": "r1", "ts": 14, "new_units": 3},
                {"event_id": "e10", "type": "resume", "task_id": "unknown_t", "ts": 14},
            ],
        },
    },
    {
        "id": "edge_18_stress_multi_group_mixed_schedule_streaming_10_windows",
        "category": "edge",
        "bug_class": "multi_group",
        "description": "Full stress workload: 6 heterogeneous groups, 10 windows, mixed schedule+streaming, cancels, resizes, preempts, late complete, duplicates.",
        "workload": _make_stress_workload(),
    },

    # =========================================================================
    # LEGACY REGRESSION CASES (6) — weight 0.10
    # =========================================================================
    {
        "id": "legacy_01_empty_events_stream",
        "category": "legacy",
        "bug_class": "cross_window",
        "description": "Empty event stream returns clean initialized ledger.",
        "workload": {
            "initial_ts": 0,
            "groups": {"g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [],
        },
    },
    {
        "id": "legacy_02_single_window_schedule_basic",
        "category": "legacy",
        "bug_class": "cross_window",
        "description": "Single-window schedule accept and full-window reject regression.",
        "workload": {
            "groups": {"g1": {"window_sec": 10, "epoch_offset": 0, "limit_units": 6}},
            "events": [
                {"event_id": "l1", "type": "schedule", "group_id": "g1", "task_id": "a", "start": 1, "end": 5, "units": 1},
                {"event_id": "l2", "type": "schedule", "group_id": "g1", "task_id": "b", "start": 5, "end": 7, "units": 1},
                {"event_id": "l3", "type": "schedule", "group_id": "g1", "task_id": "c", "start": 7, "end": 9, "units": 1},
            ],
        },
    },
    {
        "id": "legacy_03_single_window_streaming_basic",
        "category": "legacy",
        "bug_class": "cross_window",
        "description": "Single-window streaming submit + complete regression.",
        "workload": {
            "groups": {"g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 100}},
            "events": [
                {"event_id": "l1", "type": "submit", "group_id": "g1", "task_id": "a", "ts": 5, "units": 2},
                {"event_id": "l2", "type": "complete", "task_id": "a", "ts": 25},
            ],
        },
    },
    {
        "id": "legacy_04_single_window_concurrency_cap",
        "category": "legacy",
        "bug_class": "rejection_and_est",
        "description": "Single-window concurrency cap enforcement regression.",
        "workload": {
            "groups": {"g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 500, "max_concurrent_units": 4}},
            "events": [
                {"event_id": "l1", "type": "submit", "group_id": "g1", "task_id": "a", "ts": 2, "units": 3},
                {"event_id": "l2", "type": "submit", "group_id": "g1", "task_id": "b", "ts": 4, "units": 2},
                {"event_id": "l3", "type": "complete", "task_id": "a", "ts": 10},
                {"event_id": "l4", "type": "submit", "group_id": "g1", "task_id": "b", "ts": 12, "units": 2},
                {"event_id": "l5", "type": "complete", "task_id": "b", "ts": 20},
            ],
        },
    },
    {
        "id": "legacy_05_single_window_resize_and_preempt_resume",
        "category": "legacy",
        "bug_class": "lifecycle_and_carryover",
        "description": "Single-window resize + preempt + resume regression.",
        "workload": {
            "groups": {"g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 300}},
            "events": [
                {"event_id": "l1", "type": "submit", "group_id": "g1", "task_id": "a", "ts": 5, "units": 2},
                {"event_id": "l2", "type": "resize", "task_id": "a", "ts": 15, "new_units": 4},
                {"event_id": "l3", "type": "preempt", "task_id": "a", "ts": 25},
                {"event_id": "l4", "type": "resume", "task_id": "a", "ts": 35},
                {"event_id": "l5", "type": "complete", "task_id": "a", "ts": 45},
            ],
        },
    },
    {
        "id": "legacy_06_single_window_queries_and_cancel",
        "category": "legacy",
        "bug_class": "lifecycle_and_carryover",
        "description": "Single-window queries and cancel regression.",
        "workload": {
            "groups": {"g1": {"window_sec": 60, "epoch_offset": 0, "limit_units": 200}},
            "events": [
                {"event_id": "l1", "type": "submit", "group_id": "g1", "task_id": "a", "ts": 10, "units": 2},
                {"event_id": "l2", "type": "query_window", "group_id": "g1", "ts": 20},
                {"event_id": "l3", "type": "cancel", "task_id": "a", "ts": 30},
                {"event_id": "l4", "type": "query_group", "group_id": "g1", "ts": 40},
            ],
        },
    },
]
