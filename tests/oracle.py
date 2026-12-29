#!/usr/bin/env python3
"""Independent Slot-by-Slot Discrete Simulator Oracle & Invariant Auditor (Order #22725 / Bid #110410).

ZERO imports from starter/engine.py or solution/engine.py.
Independently simulates every discrete time slot t (逐时隙模拟) to compute exact
per-window actual consumption (实耗), earliest schedulable time (可调度时刻),
structured rejection reasons (拒绝原因), blocking windows, and universal ledger invariants.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Set, Tuple

_EVENT_ALIASES: Dict[str, str] = {
    "schedule": "schedule",
    "submit": "submit",
    "start": "submit",
    "checkpoint": "checkpoint",
    "tick": "checkpoint",
    "resize": "resize",
    "preempt": "preempt",
    "resume": "resume",
    "complete": "complete",
    "cancel": "cancel",
    "query_window": "query_window",
    "query_group": "query_group",
    "query_tenant": "query_group",
}


def _is_exact_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _win_idx(cfg: Dict[str, Any], ts: int) -> int:
    return (ts - cfg["epoch_offset"]) // cfg["window_sec"]


def _win_bounds(cfg: Dict[str, Any], w: int) -> Tuple[int, int]:
    s = cfg["epoch_offset"] + w * cfg["window_sec"]
    return s, s + cfg["window_sec"]


def _slot_split(cfg: Dict[str, Any], start: int, end: int, units: int) -> Dict[int, int]:
    """Discrete slot-by-slot accumulation over [start, end)."""
    if end <= start or units <= 0:
        return {}
    acc: Dict[int, int] = {}
    for slot in range(start, end):
        w = _win_idx(cfg, slot)
        acc[w] = acc.get(w, 0) + units
    return acc


def _carryover_naive(cfg: Dict[str, Any], total_by_w: Dict[int, int], target_w: int) -> int:
    cap = cfg["carryover_cap"]
    start_w = cfg["carryover_start_window"]
    limit = cfg["limit_units"]
    if cap <= 0 or target_w <= start_w:
        return 0
    # Step window by window (fast-forwarding huge empty prefixes safely when gap > cap/limit + 2)
    carry = 0
    w = start_w
    used_keys = sorted(k for k, v in total_by_w.items() if start_w <= k < target_w and v > 0)
    idx = 0
    while w < target_w:
        next_used = used_keys[idx] if idx < len(used_keys) else target_w
        if w < next_used:
            gap = next_used - w
            if gap > 50:
                carry = min(cap, carry + gap * limit)
                w = next_used
                continue
            for _ in range(gap):
                carry = min(cap, carry + limit)
            w = next_used
            continue
        eff = limit + carry
        unused = max(0, eff - total_by_w.get(w, 0))
        carry = min(cap, unused)
        w += 1
        idx += 1
    return carry


def simulate_slot_by_slot(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Independent brute-force discrete slot-by-slot simulator for Order #22725."""
    raw_groups = payload.get("groups")
    if raw_groups is None:
        raw_groups = payload.get("tenants", {})
    groups: Dict[str, Dict[str, Any]] = {}
    if isinstance(raw_groups, dict):
        g_items = sorted(raw_groups.items(), key=lambda kv: kv[0])
    else:
        g_items = sorted(
            [(str(x.get("group_id", x.get("tenant_id", ""))), x) for x in (raw_groups or [])],
            key=lambda kv: kv[0],
        )
    for gid, c in g_items:
        groups[gid] = {
            "group_id": gid,
            "window_sec": int(c.get("window_sec", c.get("window_size"))),
            "epoch_offset": int(c.get("epoch_offset", 0)),
            "limit_units": int(c.get("limit_units", c.get("hard_limit"))),
            "max_concurrent_units": None
            if c.get("max_concurrent_units") is None
            else int(c["max_concurrent_units"]),
            "carryover_cap": max(0, int(c.get("carryover_cap", 0))),
            "carryover_start_window": int(c.get("carryover_start_window", 0)),
            "exhaustion_policy": str(c.get("exhaustion_policy", "report")),
        }

    tasks: Dict[str, Dict[str, Any]] = {}
    seen_ids: Set[str] = set()
    event_results: List[Dict[str, Any]] = []
    auto_preemptions: List[Dict[str, Any]] = []
    queries: List[Dict[str, Any]] = []
    clock: Optional[int] = None
    initial_ts = int(payload.get("initial_ts", 0))

    def get_gid(ev: Dict[str, Any]) -> Optional[str]:
        tid = ev.get("task_id")
        if tid is not None and str(tid) in tasks:
            return tasks[str(tid)]["group_id"]
        g = ev.get("group_id") if ev.get("group_id") is not None else ev.get("tenant_id")
        return None if g is None else str(g)

    def conc_at(gid: str, slot: int, exclude: Optional[str] = None) -> int:
        tot = 0
        for t in tasks.values():
            if t["group_id"] != gid or t["task_id"] == exclude:
                continue
            if t["state"] == "running":
                if t["active_start_ts"] is None or slot >= t["active_start_ts"]:
                    tot += t["units"]
            elif t["kind"] == "scheduled":
                for s, e, u in t["segments"]:
                    if s <= slot < e:
                        tot += u
        return tot

    def usage_maps(gid: str, as_of: int, exclude: Optional[str] = None) -> Tuple[Dict[int, int], Dict[int, int], Dict[int, Set[str]]]:
        cfg = groups[gid]
        comm: Dict[int, int] = {}
        inf: Dict[int, int] = {}
        act: Dict[int, Set[str]] = {}
        cur_w = _win_idx(cfg, as_of)
        for t in tasks.values():
            if t["group_id"] != gid or t["task_id"] == exclude:
                continue
            for s, e, u in t["segments"]:
                for w, v in _slot_split(cfg, s, e, u).items():
                    comm[w] = comm.get(w, 0) + v
            if t["state"] == "running" and t["active_start_ts"] is not None:
                a0 = t["active_start_ts"]
                if as_of > a0:
                    for slot in range(a0, as_of):
                        w = _win_idx(cfg, slot)
                        if t["units"] > 0:
                            inf[w] = inf.get(w, 0) + t["units"]
                        act.setdefault(w, set()).add(t["task_id"])
                act.setdefault(cur_w, set()).add(t["task_id"])
        return comm, inf, act

    def win_snap(gid: str, w: int, as_of: int) -> Dict[str, Any]:
        cfg = groups[gid]
        comm, inf, act = usage_maps(gid, as_of)
        tot_map: Dict[int, int] = {}
        for k, v in comm.items():
            tot_map[k] = tot_map.get(k, 0) + v
        for k, v in inf.items():
            tot_map[k] = tot_map.get(k, 0) + v
        c_v = comm.get(w, 0)
        i_v = inf.get(w, 0)
        tot = c_v + i_v
        carry = _carryover_naive(cfg, tot_map, w)
        eff = cfg["limit_units"] + carry
        ws, we = _win_bounds(cfg, w)
        return {
            "window_index": w,
            "window_start": ws,
            "window_end": we,
            "limit_units": cfg["limit_units"],
            "carryover_in": carry,
            "effective_limit": eff,
            "committed_units": c_v,
            "inflight_units": i_v,
            "total_used_units": tot,
            "remaining_units": max(0, eff - tot),
            "overrun_units": max(0, tot - eff),
            "exhausted": tot >= eff,
            "active_task_ids": sorted(act.get(w, set())),
        }

    def check_segs(gid: str, segs: List[Tuple[int, int, int]], as_of: int, exclude: Optional[str] = None) -> Tuple[Optional[str], Optional[int]]:
        cfg = groups[gid]
        if cfg["max_concurrent_units"] is not None:
            local_slot: Dict[int, int] = {}
            for s, e, u in segs:
                if u <= 0:
                    continue
                for slot in range(s, e):
                    local_slot[slot] = local_slot.get(slot, 0) + u
            for slot in sorted(local_slot):
                if conc_at(gid, slot, exclude=exclude) + local_slot[slot] > cfg["max_concurrent_units"]:
                    return "concurrency_limit_exceeded", _win_idx(cfg, slot)

        comm, inf, _ = usage_maps(gid, as_of, exclude=exclude)
        base: Dict[int, int] = {}
        for k, v in comm.items():
            base[k] = base.get(k, 0) + v
        for k, v in inf.items():
            base[k] = base.get(k, 0) + v

        delta: Dict[int, int] = {}
        for s, e, u in segs:
            for w, v in _slot_split(cfg, s, e, u).items():
                delta[w] = delta.get(w, 0) + v
        if not delta:
            return None, None
        prop = dict(base)
        for w, v in delta.items():
            prop[w] = prop.get(w, 0) + v
        check_ws = set(delta.keys())
        if cfg["carryover_cap"] > 0:
            min_w = min(delta.keys())
            for w, v in base.items():
                if v > 0 and w > min_w:
                    check_ws.add(w)
        for w in sorted(check_ws):
            eff = cfg["limit_units"] + _carryover_naive(cfg, prop, w)
            if prop.get(w, 0) > eff:
                return "window_quota_exceeded", w
        return None, None

    def brute_earliest_schedule(gid: str, start: int, dur: int, units: int, as_of: int) -> Optional[int]:
        cfg = groups[gid]
        if dur == 0 or units == 0:
            return start
        if cfg["max_concurrent_units"] is not None:
            run_u = sum(t["units"] for t in tasks.values() if t["group_id"] == gid and t["state"] == "running")
            if run_u + units > cfg["max_concurrent_units"]:
                return None
        if cfg["limit_units"] + cfg["carryover_cap"] < units:
            return None
        if cfg["carryover_cap"] == 0:
            m = cfg["limit_units"] // units if cfg["limit_units"] > 0 else 0
            if m == 0 or (m < cfg["window_sec"] and dur > 2 * m):
                return None
        max_end = max(start, as_of)
        for t in tasks.values():
            if t["group_id"] == gid:
                for _, e, _ in t["segments"]:
                    max_end = max(max_end, e)
        k_after = _win_idx(cfg, max_end) + 1
        sat = ((cfg["carryover_cap"] // cfg["limit_units"]) + 2) if (cfg["carryover_cap"] > 0 and cfg["limit_units"] > 0) else 0
        p_start, _ = _win_bounds(cfg, k_after + sat)
        limit_t = p_start + cfg["window_sec"]
        for t_cand in range(start, limit_t + 1):
            r, _ = check_segs(gid, [(t_cand, t_cand + dur, units)], as_of)
            if r is None:
                return t_cand
        return None

    def brute_earliest_streaming(gid: str, ts: int, add_units: int, min_adm: int) -> Optional[int]:
        cfg = groups[gid]
        if add_units <= 0:
            return ts
        run_u = sum(t["units"] for t in tasks.values() if t["group_id"] == gid and t["state"] == "running")
        if cfg["max_concurrent_units"] is not None and run_u + add_units > cfg["max_concurrent_units"]:
            return None
        if cfg["limit_units"] + cfg["carryover_cap"] < run_u + add_units:
            return None
        max_end = ts
        for t in tasks.values():
            if t["group_id"] == gid:
                for _, e, _ in t["segments"]:
                    max_end = max(max_end, e)
        k_after = _win_idx(cfg, max_end) + 1
        sat = ((cfg["carryover_cap"] // cfg["limit_units"]) + 2) if (cfg["carryover_cap"] > 0 and cfg["limit_units"] > 0) else 0
        p_start, _ = _win_bounds(cfg, k_after + sat)
        limit_t = p_start + cfg["window_sec"]
        for t_cand in range(ts + 1, limit_t + 1):
            c = conc_at(gid, t_cand)
            if cfg["max_concurrent_units"] is not None and c + add_units > cfg["max_concurrent_units"]:
                continue
            w = _win_idx(cfg, t_cand)
            _, we = _win_bounds(cfg, w)
            snap = win_snap(gid, w, ts)
            h = min(max(1, min_adm), we - t_cand)
            if snap["remaining_units"] >= (c + add_units) * h:
                return t_cand
        return None

    def tick_auto_preempt(from_ts: int, to_ts: int) -> None:
        """Slot-by-slot discrete stepping for auto_preempt groups."""
        step_ev: List[Dict[str, Any]] = []
        for gid in sorted(groups):
            cfg = groups[gid]
            if cfg["exhaustion_policy"] != "auto_preempt":
                continue
            has_run = any(t["group_id"] == gid and t["state"] == "running" and t["units"] > 0 for t in tasks.values())
            if not has_run:
                continue
            for slot in range(from_ts, to_ts):
                w = _win_idx(cfg, slot)
                while True:
                    rpos = [t for t in tasks.values() if t["group_id"] == gid and t["state"] == "running" and t["units"] > 0]
                    if not rpos:
                        break
                    active_u = sum(t["units"] for t in rpos)
                    snap = win_snap(gid, w, slot)
                    if snap["remaining_units"] >= active_u:
                        break
                    rpos.sort(key=lambda x: x["task_id"], reverse=True)
                    rpos.sort(key=lambda x: x["last_start_ts"], reverse=True)
                    rpos.sort(key=lambda x: x["priority"])
                    vic = rpos[0]
                    if slot > vic["active_start_ts"]:
                        vic["segments"].append((vic["active_start_ts"], slot, vic["units"]))
                    vic["state"] = "preempted"
                    vic["active_start_ts"] = None
                    vic["last_transition_ts"] = slot
                    step_ev.append(
                        {"ts": slot, "group_id": gid, "task_id": vic["task_id"], "window": w, "reason": "quota_exhausted"}
                    )
                if not any(t["group_id"] == gid and t["state"] == "running" and t["units"] > 0 for t in tasks.values()):
                    break
        step_ev.sort(key=lambda p: (p["ts"], p["group_id"]))
        auto_preemptions.extend(step_ev)

    def eff_state(t: Dict[str, Any], as_of: int) -> str:
        if t["kind"] == "scheduled" and t["state"] == "scheduled" and t["scheduled_end_ts"] is not None:
            if as_of >= t["scheduled_end_ts"]:
                return "completed"
        return t["state"]

    def rec_ev(ev: Dict[str, Any], et: str, st: str, rsn: Optional[str], gid: Optional[str], ts: int, bw: Optional[int] = None, est: Optional[int] = None) -> None:
        event_results.append(
            {
                "event_id": ev.get("event_id"),
                "type": et,
                "status": st,
                "reason": rsn,
                "blocking_window": bw,
                "earliest_schedulable_ts": est,
                "task_id": ev.get("task_id"),
                "group_id": gid,
                "ts": ts,
            }
        )

    for ev in payload.get("events", []):
        raw_t = str(ev.get("type", ""))
        et = _EVENT_ALIASES.get(raw_t, raw_t)
        if et == "schedule":
            start = int(ev.get("start", ev.get("start_ts", ev.get("ts", 0))))
            ts = int(ev.get("ts", start))
        else:
            ts = int(ev["ts"])
        ev_id = ev.get("event_id")
        if isinstance(ev_id, str) and ev_id != "":
            if ev_id in seen_ids:
                rec_ev(ev, et, "duplicate", "duplicate_event_id", get_gid(ev), ts)
                continue
            seen_ids.add(ev_id)

        if et in ("submit", "resize", "preempt", "resume") and clock is not None and ts < clock:
            rec_ev(ev, et, "rejected", "out_of_order_event", get_gid(ev), ts)
            continue

        if clock is None:
            clock = ts
        elif ts > clock:
            tick_auto_preempt(clock, ts)
            clock = ts

        if et == "schedule":
            gid = (ev.get("group_id") if ev.get("group_id") is not None else ev.get("tenant_id")) or ""
            gid = str(gid)
            tid = str(ev.get("task_id", ""))
            start = int(ev.get("start", ev.get("start_ts", ts)))
            end = int(ev.get("end", ev.get("end_ts", start)))
            units = int(ev.get("units", 1))
            prio = int(ev.get("priority", 0))
            if gid not in groups:
                rec_ev(ev, et, "rejected", "unknown_group", gid, ts)
                continue
            if tid in tasks:
                rec_ev(ev, et, "rejected", "duplicate_task_id", gid, ts)
                continue
            if units < 0:
                rec_ev(ev, et, "rejected", "invalid_units", gid, ts)
                continue
            if end < start:
                rec_ev(ev, et, "rejected", "invalid_interval", gid, ts)
                continue
            if end > start and units > 0:
                rsn, bw = check_segs(gid, [(start, end, units)], clock)
                if rsn is not None:
                    est = brute_earliest_schedule(gid, start, end - start, units, clock)
                    rec_ev(ev, et, "rejected", rsn, gid, ts, bw, est)
                    continue
            tasks[tid] = {
                "task_id": tid,
                "group_id": gid,
                "kind": "scheduled",
                "state": "completed" if end == start else "scheduled",
                "units": units,
                "priority": prio,
                "submit_ts": start,
                "last_start_ts": start,
                "last_transition_ts": start,
                "active_start_ts": None,
                "scheduled_end_ts": end,
                "terminal_ts": start if end == start else None,
                "segments": [(start, end, units)] if end > start else [],
            }
            rec_ev(ev, et, "accepted", None, gid, ts, None, start)

        elif et == "submit":
            gid = str((ev.get("group_id") if ev.get("group_id") is not None else ev.get("tenant_id")) or "")
            tid = str(ev.get("task_id", ""))
            units = int(ev.get("units", 0))
            prio = int(ev.get("priority", 0))
            min_adm = int(ev.get("min_admission_sec", 1))
            if gid not in groups:
                rec_ev(ev, et, "rejected", "unknown_group", gid, ts)
                continue
            if tid in tasks:
                rec_ev(ev, et, "rejected", "duplicate_task_id", gid, ts)
                continue
            if units < 0:
                rec_ev(ev, et, "rejected", "invalid_units", gid, ts)
                continue
            cfg = groups[gid]
            c = conc_at(gid, ts)
            w = _win_idx(cfg, ts)
            _, we = _win_bounds(cfg, w)
            if cfg["max_concurrent_units"] is not None and c + units > cfg["max_concurrent_units"]:
                rec_ev(ev, et, "rejected", "concurrency_limit_exceeded", gid, ts, w, brute_earliest_streaming(gid, ts, units, min_adm))
                continue
            if units > 0:
                snap = win_snap(gid, w, ts)
                h = min(max(1, min_adm), we - ts)
                if snap["remaining_units"] < (c + units) * h:
                    rec_ev(ev, et, "rejected", "window_quota_exceeded", gid, ts, w, brute_earliest_streaming(gid, ts, units, min_adm))
                    continue
            tasks[tid] = {
                "task_id": tid,
                "group_id": gid,
                "kind": "streaming",
                "state": "running",
                "units": units,
                "priority": prio,
                "submit_ts": ts,
                "last_start_ts": ts,
                "last_transition_ts": ts,
                "active_start_ts": ts,
                "scheduled_end_ts": None,
                "terminal_ts": None,
                "segments": [],
            }
            rec_ev(ev, et, "accepted", None, gid, ts, None, ts)

        elif et == "checkpoint":
            rec_ev(ev, et, "accepted", None, get_gid(ev), ts)

        elif et == "resize":
            tid = str(ev.get("task_id", ""))
            nu = int(ev.get("new_units", 0))
            t = tasks.get(tid)
            if t is None:
                rec_ev(ev, et, "rejected", "unknown_task", get_gid(ev), ts)
                continue
            if nu < 0:
                rec_ev(ev, et, "rejected", "invalid_units", t["group_id"], ts)
                continue
            if eff_state(t, ts) in ("completed", "cancelled"):
                rec_ev(ev, et, "rejected", "already_terminal", t["group_id"], ts)
                continue
            if ts < t["last_transition_ts"]:
                rec_ev(ev, et, "rejected", "timestamp_before_last_transition", t["group_id"], ts)
                continue
            gid = t["group_id"]
            cfg = groups[gid]
            if t["kind"] == "scheduled":
                if ts >= t["scheduled_end_ts"]:
                    rec_ev(ev, et, "rejected", "already_terminal", gid, ts)
                    continue
                psegs: List[Tuple[int, int, int]] = []
                for s, e, u in t["segments"]:
                    if e <= ts:
                        psegs.append((s, e, u))
                    elif s < ts < e:
                        psegs.append((s, ts, u))
                        psegs.append((ts, e, nu))
                    else:
                        psegs.append((s, e, nu))
                if nu > t["units"]:
                    rsn, bw = check_segs(gid, psegs, clock, exclude=tid)
                    if rsn is not None:
                        rec_ev(ev, et, "rejected", rsn, gid, ts, bw)
                        continue
                t["segments"] = psegs
                t["units"] = nu
                t["last_transition_ts"] = ts
                rec_ev(ev, et, "accepted", None, gid, ts)
                continue
            if t["state"] == "running":
                delta = nu - t["units"]
                if delta > 0:
                    c = conc_at(gid, ts)
                    w = _win_idx(cfg, ts)
                    if cfg["max_concurrent_units"] is not None and c + delta > cfg["max_concurrent_units"]:
                        rec_ev(ev, et, "rejected", "concurrency_limit_exceeded", gid, ts, w, brute_earliest_streaming(gid, ts, delta, 1))
                        continue
                    snap = win_snap(gid, w, ts)
                    if snap["remaining_units"] < (c + delta):
                        rec_ev(ev, et, "rejected", "window_quota_exceeded", gid, ts, w, brute_earliest_streaming(gid, ts, delta, 1))
                        continue
                if ts > t["active_start_ts"]:
                    t["segments"].append((t["active_start_ts"], ts, t["units"]))
                t["active_start_ts"] = ts
            t["units"] = nu
            t["last_transition_ts"] = ts
            rec_ev(ev, et, "accepted", None, gid, ts)

        elif et == "preempt":
            tid = str(ev.get("task_id", ""))
            t = tasks.get(tid)
            if t is None:
                rec_ev(ev, et, "rejected", "unknown_task", get_gid(ev), ts)
                continue
            if t["state"] != "running":
                rec_ev(ev, et, "rejected", "not_running", t["group_id"], ts)
                continue
            if ts < t["active_start_ts"]:
                rec_ev(ev, et, "rejected", "timestamp_before_last_transition", t["group_id"], ts)
                continue
            if ts > t["active_start_ts"]:
                t["segments"].append((t["active_start_ts"], ts, t["units"]))
            t["state"] = "preempted"
            t["active_start_ts"] = None
            t["last_transition_ts"] = ts
            rec_ev(ev, et, "accepted", None, t["group_id"], ts)

        elif et == "resume":
            tid = str(ev.get("task_id", ""))
            min_adm = int(ev.get("min_admission_sec", 1))
            t = tasks.get(tid)
            if t is None:
                rec_ev(ev, et, "rejected", "unknown_task", get_gid(ev), ts)
                continue
            if t["state"] != "preempted":
                rec_ev(ev, et, "rejected", "not_preempted", t["group_id"], ts)
                continue
            if ts < t["last_transition_ts"]:
                rec_ev(ev, et, "rejected", "timestamp_before_last_transition", t["group_id"], ts)
                continue
            gid = t["group_id"]
            cfg = groups[gid]
            c = conc_at(gid, ts)
            w = _win_idx(cfg, ts)
            _, we = _win_bounds(cfg, w)
            if cfg["max_concurrent_units"] is not None and c + t["units"] > cfg["max_concurrent_units"]:
                rec_ev(ev, et, "rejected", "concurrency_limit_exceeded", gid, ts, w, brute_earliest_streaming(gid, ts, t["units"], min_adm))
                continue
            if t["units"] > 0:
                snap = win_snap(gid, w, ts)
                h = min(max(1, min_adm), we - ts)
                if snap["remaining_units"] < (c + t["units"]) * h:
                    rec_ev(ev, et, "rejected", "window_quota_exceeded", gid, ts, w, brute_earliest_streaming(gid, ts, t["units"], min_adm))
                    continue
            t["state"] = "running"
            t["active_start_ts"] = ts
            t["last_start_ts"] = ts
            t["last_transition_ts"] = ts
            rec_ev(ev, et, "accepted", None, gid, ts, None, ts)

        elif et in ("complete", "cancel"):
            tid = str(ev.get("task_id", ""))
            t = tasks.get(tid)
            if t is None:
                rec_ev(ev, et, "rejected", "unknown_task", get_gid(ev), ts)
                continue
            if t["state"] in ("completed", "cancelled"):
                rec_ev(ev, et, "rejected", "already_terminal", t["group_id"], ts)
                continue
            gid = t["group_id"]
            if t["kind"] == "scheduled":
                if ts >= t["scheduled_end_ts"]:
                    rec_ev(ev, et, "rejected", "already_terminal", gid, ts)
                    continue
                if et == "complete" and ts < t["submit_ts"]:
                    rec_ev(ev, et, "rejected", "timestamp_before_last_transition", gid, ts)
                    continue
                t["segments"] = [(s, min(e, ts), u) for s, e, u in t["segments"] if s < ts]
                t["state"] = "completed" if et == "complete" else "cancelled"
                t["terminal_ts"] = ts
                t["last_transition_ts"] = ts
                rec_ev(ev, et, "accepted", None, gid, ts)
                continue
            if t["state"] == "running":
                if ts < t["active_start_ts"]:
                    rec_ev(ev, et, "rejected", "timestamp_before_last_transition", gid, ts)
                    continue
                if ts > t["active_start_ts"]:
                    t["segments"].append((t["active_start_ts"], ts, t["units"]))
                t["active_start_ts"] = None
            elif ts < t["last_transition_ts"]:
                rec_ev(ev, et, "rejected", "timestamp_before_last_transition", gid, ts)
                continue
            t["state"] = "completed" if et == "complete" else "cancelled"
            t["terminal_ts"] = ts
            t["last_transition_ts"] = ts
            rec_ev(ev, et, "accepted", None, gid, ts)

        elif et == "query_window":
            gid = str((ev.get("group_id") if ev.get("group_id") is not None else ev.get("tenant_id")) or "")
            if gid not in groups:
                rec_ev(ev, et, "rejected", "unknown_group", gid, ts)
                continue
            w = int(ev["window_index"]) if ev.get("window_index") is not None else _win_idx(groups[gid], clock)
            snap = win_snap(gid, w, clock)
            queries.append({"event_id": ev.get("event_id"), "type": "query_window", "group_id": gid, "ts": clock, **snap})
            rec_ev(ev, et, "accepted", None, gid, ts)

        elif et == "query_group":
            gid = str((ev.get("group_id") if ev.get("group_id") is not None else ev.get("tenant_id")) or "")
            if gid not in groups:
                rec_ev(ev, et, "rejected", "unknown_group", gid, ts)
                continue
            comm, inf, act = usage_maps(gid, clock)
            ws = set(comm.keys()) | set(inf.keys()) | set(act.keys()) | {_win_idx(groups[gid], clock)}
            wout = {str(w): win_snap(gid, w, clock) for w in sorted(ws)}
            queries.append(
                {
                    "event_id": ev.get("event_id"),
                    "type": "query_group",
                    "group_id": gid,
                    "ts": clock,
                    "current_window": _win_idx(groups[gid], clock),
                    "concurrent_units": conc_at(gid, clock),
                    "running_task_ids": sorted(
                        t["task_id"]
                        for t in tasks.values()
                        if t["group_id"] == gid
                        and (t["state"] == "running" or (t["kind"] == "scheduled" and any(s <= clock < e for s, e, _ in t["segments"])))
                    ),
                    "total_committed_units": sum(x["committed_units"] for x in wout.values()),
                    "total_inflight_units": sum(x["inflight_units"] for x in wout.values()),
                    "total_used_units": sum(x["total_used_units"] for x in wout.values()),
                    "windows": wout,
                }
            )
            rec_ev(ev, et, "accepted", None, gid, ts)

        else:
            rec_ev(ev, et, "rejected", "unknown_event_type", get_gid(ev), ts)

    final_ts = initial_ts if clock is None else clock
    groups_out: Dict[str, Any] = {}
    for gid in sorted(groups):
        cfg = groups[gid]
        comm, inf, act = usage_maps(gid, final_ts)
        ws = sorted(set(comm.keys()) | set(inf.keys()) | set(act.keys()))
        wout = {}
        for w in ws:
            snap = win_snap(gid, w, final_ts)
            if snap["total_used_units"] > 0 or snap["active_task_ids"]:
                wout[str(w)] = snap
        groups_out[gid] = {
            "window_sec": cfg["window_sec"],
            "epoch_offset": cfg["epoch_offset"],
            "limit_units": cfg["limit_units"],
            "max_concurrent_units": cfg["max_concurrent_units"],
            "carryover_cap": cfg["carryover_cap"],
            "carryover_start_window": cfg["carryover_start_window"],
            "exhaustion_policy": cfg["exhaustion_policy"],
            "concurrent_units": conc_at(gid, final_ts),
            "running_task_ids": sorted(
                t["task_id"]
                for t in tasks.values()
                if t["group_id"] == gid
                and (t["state"] == "running" or (t["kind"] == "scheduled" and any(s <= final_ts < e for s, e, _ in t["segments"])))
            ),
            "total_committed_units": sum(x["committed_units"] for x in wout.values()),
            "total_inflight_units": sum(x["inflight_units"] for x in wout.values()),
            "total_used_units": sum(x["total_used_units"] for x in wout.values()),
            "windows": wout,
        }

    tasks_out: Dict[str, Any] = {}
    for tid in sorted(tasks):
        t = tasks[tid]
        cfg = groups[t["group_id"]]
        per_w: Dict[int, int] = {}
        for s, e, u in t["segments"]:
            for w, v in _slot_split(cfg, s, e, u).items():
                per_w[w] = per_w.get(w, 0) + v
        c_tot = sum(per_w.values())
        act_sec = sum(e - s for s, e, _ in t["segments"])
        i_tot = 0
        if t["state"] == "running" and t["active_start_ts"] is not None and final_ts > t["active_start_ts"]:
            act_sec += final_ts - t["active_start_ts"]
            for w, v in _slot_split(cfg, t["active_start_ts"], final_ts, t["units"]).items():
                per_w[w] = per_w.get(w, 0) + v
                i_tot += v
        st = eff_state(t, final_ts)
        term = t["terminal_ts"]
        if st == "completed" and term is None and t["scheduled_end_ts"] is not None:
            term = t["scheduled_end_ts"]
        tasks_out[tid] = {
            "task_id": tid,
            "group_id": t["group_id"],
            "kind": t["kind"],
            "state": st,
            "units": t["units"],
            "priority": t["priority"],
            "submit_ts": t["submit_ts"],
            "active_start_ts": t["active_start_ts"],
            "scheduled_end_ts": t["scheduled_end_ts"],
            "terminal_ts": term,
            "total_active_sec": act_sec,
            "total_usage_units": c_tot + i_tot,
            "committed_units": c_tot,
            "inflight_units": i_tot,
            "per_window_usage": {str(k): v for k, v in sorted(per_w.items()) if v > 0},
            "segments": [[s, e, u] for s, e, u in t["segments"]],
        }

    return {
        "status": "ok",
        "final_ts": final_ts,
        "event_results": event_results,
        "auto_preemptions": auto_preemptions,
        "queries": queries,
        "groups": groups_out,
        "tasks": tasks_out,
    }


def _check_schema(out: Any) -> List[str]:
    if not isinstance(out, dict):
        return ["B1_SCHEMA:output_not_dict"]
    req = ("status", "final_ts", "event_results", "auto_preemptions", "queries", "groups", "tasks")
    miss = [k for k in req if k not in out]
    if miss:
        return [f"B1_SCHEMA:missing_keys={miss}"]
    if out["status"] != "ok":
        return [f"B1_SCHEMA:status={out['status']}"]
    if not _is_exact_int(out["final_ts"]):
        return ["B1_SCHEMA:final_ts_not_int"]
    return []


def _check_invariants(out: Dict[str, Any]) -> List[str]:
    blockers: List[str] = []
    tasks = out.get("tasks") or {}
    groups = out.get("groups") or {}

    for tid, t in tasks.items():
        for fld in ("total_active_sec", "total_usage_units", "committed_units", "inflight_units"):
            if not _is_exact_int(t.get(fld)):
                blockers.append(f"B1_SCHEMA:task_{tid}_{fld}_not_int")
        pw = t.get("per_window_usage") or {}
        if any(not _is_exact_int(v) or v <= 0 for v in pw.values()):
            blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:task_{tid}_invalid_per_window_values")
        if sum(pw.values()) != t.get("total_usage_units"):
            blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:task_{tid}_per_window_sum_mismatch")
        if t.get("committed_units", -1) + t.get("inflight_units", -1) != t.get("total_usage_units"):
            blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:task_{tid}_comm_plus_inf_mismatch")

    for gid, g in groups.items():
        g_tasks = [t for t in tasks.values() if t.get("group_id") == gid]
        wins = g.get("windows") or {}
        sum_comm = 0
        sum_inf = 0
        for wk, w in wins.items():
            for fld in (
                "window_index", "window_start", "window_end", "limit_units", "carryover_in",
                "effective_limit", "committed_units", "inflight_units", "total_used_units",
                "remaining_units", "overrun_units",
            ):
                if not _is_exact_int(w.get(fld)):
                    blockers.append(f"B1_SCHEMA:group_{gid}_w{wk}_{fld}_not_int")
            if w["committed_units"] + w["inflight_units"] != w["total_used_units"]:
                blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_w{wk}_tot_mismatch")
            if w["remaining_units"] != max(0, w["effective_limit"] - w["total_used_units"]):
                blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_w{wk}_remaining_mismatch")
            if w["overrun_units"] != max(0, w["total_used_units"] - w["effective_limit"]):
                blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_w{wk}_overrun_mismatch")
            task_w_sum = sum(t.get("per_window_usage", {}).get(wk, 0) for t in g_tasks)
            if task_w_sum != w["total_used_units"]:
                blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_w{wk}_task_reconcile({task_w_sum}!={w['total_used_units']})")
            if g.get("exhaustion_policy") == "auto_preempt" and w["overrun_units"] > 0:
                blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_w{wk}_auto_preempt_overrun")
            sum_comm += w["committed_units"]
            sum_inf += w["inflight_units"]
        if sum_comm != g.get("total_committed_units") or sum_inf != g.get("total_inflight_units"):
            blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_totals_mismatch")
        if g.get("max_concurrent_units") is not None and g.get("concurrent_units", 0) > g["max_concurrent_units"]:
            blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:group_{gid}_concurrency_exceeded")

    # Rejected schedule/submit tasks must never enter tasks ledger (拒绝后仍占额度)
    for er in out.get("event_results") or []:
        if er.get("type") in ("schedule", "submit") and er.get("status") == "rejected" and er.get("reason") != "duplicate_task_id":
            tid = er.get("task_id")
            if tid and tid in tasks:
                # Only a blocker if never accepted by another event
                accepted_same = any(
                    o.get("task_id") == tid and o.get("type") in ("schedule", "submit") and o.get("status") == "accepted"
                    for o in (out.get("event_results") or [])
                )
                if not accepted_same:
                    blockers.append(f"B3_REJECTED_QUOTA_LEAK:rejected_task_in_ledger_{tid}")

    return blockers


def verify_case(case_spec: Dict[str, Any], candidate_output: Any) -> Tuple[bool, List[str], List[str]]:
    blockers = _check_schema(candidate_output)
    if blockers:
        return False, blockers, blockers

    blockers.extend(_check_invariants(candidate_output))
    expected = simulate_slot_by_slot(case_spec["workload"])
    diffs: List[str] = []
    bug_cls = case_spec.get("bug_class", "cross_window")

    def tag(detail: str) -> None:
        if bug_cls == "cross_window":
            blockers.append(f"B2_CROSS_WINDOW_UNDERCOUNT:{detail}")
        elif bug_cls == "rejection_and_est":
            blockers.append(f"B3_REJECTED_QUOTA_LEAK:{detail}")
        elif bug_cls == "multi_group":
            blockers.append(f"B4_CROSS_GROUP_CONTAMINATION:{detail}")
        elif bug_cls == "lifecycle_and_carryover":
            blockers.append(f"B5_CONSERVATION_AND_LIFECYCLE:{detail}")
        elif bug_cls == "idempotency_and_late":
            blockers.append(f"B6_IDEMPOTENCY_AND_LATE_EVENTS:{detail}")

    if candidate_output.get("final_ts") != expected["final_ts"]:
        diffs.append(f"final_ts: got={candidate_output.get('final_ts')} exp={expected['final_ts']}")
        tag("final_ts")

    c_ers = candidate_output.get("event_results") or []
    e_ers = expected["event_results"]
    if len(c_ers) != len(e_ers):
        diffs.append(f"event_results_len: got={len(c_ers)} exp={len(e_ers)}")
        tag("event_results_len")
    else:
        for i, (ce, ee) in enumerate(zip(c_ers, e_ers)):
            for fld in ("status", "reason", "blocking_window", "earliest_schedulable_ts", "group_id", "task_id"):
                if ce.get(fld) != ee.get(fld):
                    diffs.append(f"event[{i}].{fld}: got={ce.get(fld)} exp={ee.get(fld)}")
                    if fld in ("reason", "blocking_window", "earliest_schedulable_ts") or ee["status"] == "rejected":
                        blockers.append(f"B3_REJECTED_QUOTA_LEAK:event_{i}_{fld}")
                    elif ee["status"] == "duplicate":
                        blockers.append(f"B6_IDEMPOTENCY_AND_LATE_EVENTS:event_{i}_{fld}")
                    else:
                        tag(f"event_{i}_{fld}")

    if candidate_output.get("auto_preemptions") != expected["auto_preemptions"]:
        diffs.append(f"auto_preemptions: got={candidate_output.get('auto_preemptions')} exp={expected['auto_preemptions']}")
        blockers.append("B5_CONSERVATION_AND_LIFECYCLE:auto_preemptions")

    if candidate_output.get("queries") != expected["queries"]:
        diffs.append("queries_mismatch")
        tag("queries")

    c_groups = candidate_output.get("groups") or {}
    e_groups = expected["groups"]
    if set(c_groups.keys()) != set(e_groups.keys()):
        diffs.append(f"groups_keys: got={sorted(c_groups)} exp={sorted(e_groups)}")
        blockers.append("B4_CROSS_GROUP_CONTAMINATION:group_keys")
    else:
        for gid, eg in e_groups.items():
            cg = c_groups[gid]
            for fld in ("concurrent_units", "running_task_ids", "total_committed_units", "total_inflight_units", "total_used_units", "windows"):
                if cg.get(fld) != eg.get(fld):
                    diffs.append(f"group[{gid}].{fld}: got={cg.get(fld)} exp={eg.get(fld)}")
                    tag(f"group_{gid}_{fld}")

    c_tasks = candidate_output.get("tasks") or {}
    e_tasks = expected["tasks"]
    if set(c_tasks.keys()) != set(e_tasks.keys()):
        diffs.append(f"tasks_keys: got={sorted(c_tasks)} exp={sorted(e_tasks)}")
        tag("tasks_keys")
    else:
        for tid, et in e_tasks.items():
            ct = c_tasks[tid]
            for fld in ("state", "units", "total_active_sec", "total_usage_units", "committed_units", "inflight_units", "per_window_usage", "segments"):
                if ct.get(fld) != et.get(fld):
                    diffs.append(f"task[{tid}].{fld}: got={ct.get(fld)} exp={et.get(fld)}")
                    tag(f"task_{tid}_{fld}")

    uniq = list(dict.fromkeys(blockers))
    return (len(diffs) == 0 and len(uniq) == 0), uniq, diffs
