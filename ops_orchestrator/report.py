"""Human-readable CLI report rendering."""
from __future__ import annotations

from typing import Any

from .comparison import CompareRow
from .engine import RunResult
from .sources import CollectionReport, Inventory

KEY_EVENT_KINDS = {
    "run_started",
    "batch_opened",
    "instance_admitted",
    "command_acked",
    "load_dispatched",
    "agent_load_rejected",
    "load_retry_scheduled",
    "config_effective_confirmed",
    "risk_admit_unhealthy",
    "rolling_skip_unhealthy",
    "admission_deferred",
    "rollback_dispatched",
    "agent_restore_applied",
    "rollback_effective_confirmed",
    "instance_done",
    "instance_rolled_back",
    "instance_blocked",
    "group_blocked",
    "blocker_declared",
}

STATUS_LABEL = {
    "effective": "EFFECTIVE (scope fully rotated)",
    "blocked": "BLOCKED (a blocker stopped later groups)",
    "timeout": "TIMEOUT (some instances never settled)",
}


def _table(headers: list[str], rows: list[list[Any]]) -> str:
    str_rows = [[("" if v is None else str(v)) for v in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in str_rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], _display_len(cell))

    def line(cells: list[str]) -> str:
        return "  ".join(_pad(c, widths[i]) for i, c in enumerate(cells)).rstrip()

    sep = "  ".join("-" * w for w in widths)
    out = [line(headers), sep]
    out.extend(line(r) for r in str_rows)
    return "\n".join(out)


def _display_len(s: str) -> int:
    # Chinese characters are double-width in a terminal; count them as 2.
    return sum(2 if ord(ch) > 0x2E7F else 1 for ch in s)


def _pad(s: str, width: int) -> str:
    return s + " " * max(0, width - _display_len(s))


def format_collection(inv: Inventory, report: CollectionReport) -> str:
    lines: list[str] = []
    lines.append("=" * 78)
    lines.append(" 运维编排器 · 实例采集 (inventory + probes)")
    lines.append("=" * 78)
    lines.append(
        f"scope selector: {inv.scope}   target config: "
        f"{inv.config.get('target_version', '?')}"
    )
    lines.append(
        f"inventory instances={len(inv.instances)}  matched by probe="
        f"{len(report.matched)}  probe-missing={len(report.probe_missing)}  "
        f"orphan probes={len(report.orphan_probes)}"
    )
    if report.probe_missing:
        lines.append(f"  ! inventory-only (no probe): {', '.join(report.probe_missing)}")
    if report.orphan_probes:
        lines.append(f"  ! orphan probes (not in inventory): {', '.join(report.orphan_probes)}")
    lines.append("")
    rows = [
        [
            r["instance_id"], r["group"], r["role"], r["probe_health"],
            r["inventory_config"], r["probe_loaded_version"],
            "MAINT" if r["maintenance"] else "-", r["load_state"],
            (r["last_error"] or "")[:48],
        ]
        for r in report.rows
    ]
    lines.append(
        _table(
            ["INSTANCE", "GROUP", "ROLE", "HEALTH", "INV-CFG", "PROBE-LOADED",
             "MAINT", "LOAD", "ERROR"],
            rows,
        )
    )
    lines.append("")
    lines.append(
        "note: rollout decisions use PROBE-LOADED (actual effect), never the "
        "inventory config or the command ACK."
    )
    return "\n".join(lines)


def format_run(result: RunResult, events_mode: str = "key") -> str:
    lines: list[str] = []
    lines.append("=" * 78)
    lines.append(
        f" RUN  scenario={result.scenario}  strategy={result.strategy}  "
        f"trace={result.trace_hash}"
    )
    lines.append("=" * 78)
    lines.append(
        f"target={result.target['target_version']} "
        f"value={result.target['target_value']}  scope={result.scope}  "
        f"virtual ticks={result.ticks_elapsed}"
    )
    lines.append(
        f"STATUS: {STATUS_LABEL.get(result.status, result.status).upper()}"
    )
    t = result.totals
    lines.append(
        f"totals: effective={t.get('done', 0)}  rolled_back="
        f"{t.get('rolled_back', 0)}  blocked={t.get('blocked', 0)}  "
        f"failed={t.get('failed', 0)}  active={t.get('active', 0)}  "
        f"pending={t.get('pending', 0)}"
    )
    m = result.metrics
    lines.append(
        f"queue commands={m['commands_enqueued']}  retries={m['load_retries']}  "
        f"probe polls={m['probe_polls']}  queue peak={m['queue_peak_depth']}  "
        f"max maintenance/group observed="
        f"{m['max_concurrent_maintenance_global']}  "
        f"min healthy serving={m['min_healthy_serving_global']}  "
        f"invariant violations={len(m['invariant_violations'])}  "
        f"capacity-risk ticks={m['capacity_risk_ticks']}"
    )
    lines.append("")

    lines.append("-- per replica group ------------------------------------------------")
    lines.append(
        _table(
            ["GROUP", "SIZE", "EFFECTIVE", "ROLLBACK", "BLOCKED",
             "MAX-MAINT", "MIN-HEALTHY-SERVING", "RISK-TICKS"],
            [
                [
                    g["group"], g["size"], g["effective"], g["rolled_back"],
                    g["blocked"], g["max_maintenance_observed"],
                    g["min_healthy_serving"], g["risk_events"],
                ]
                for g in result.groups
            ],
        )
    )
    lines.append("")

    lines.append("-- instances ------------------------------------------------------")
    lines.append(
        _table(
            ["INSTANCE", "GROUP", "PHASE", "LOADED", "ATT", "ADMIT@",
             "EFFECT@", "SETTLE@"],
            [
                [
                    i["instance_id"], i["group"], i["phase"],
                    i["final_loaded_version"] or "-", i["load_attempts"],
                    i["admitted_tick"] if i["admitted_tick"] is not None else "-",
                    i["effective_tick"] if i["effective_tick"] is not None else "-",
                    i["settled_tick"] if i["settled_tick"] is not None else "-",
                ]
                for i in result.instances
            ],
        )
    )
    lines.append("")

    if result.blockers:
        lines.append("!" * 78)
        for b in result.blockers:
            lines.append("!! BLOCKING INSTANCE (定位阻断后续组的实例):")
            for ln in b["banner"].splitlines():
                lines.append("!! " + ln)
        lines.append("!" * 78)
        lines.append("")

    if events_mode != "none":
        lines.append(f"-- timeline ({events_mode} events) ---------------------------------")
        shown = 0
        for ev in result.events:
            if events_mode == "key" and ev["kind"] not in KEY_EVENT_KINDS:
                continue
            loc = ev["instance_id"] or ev.get("group") or "-"
            lines.append(
                f"  t={ev['tick']:>3} [{ev['kind']:<28}] {loc:<14} {ev['message']}"
            )
            shown += 1
        if shown == 0:
            lines.append("  (no events)")
        lines.append("")

    if m["invariant_violations"]:
        lines.append("!! SAFETY INVARIANT VIOLATIONS:")
        for v in m["invariant_violations"]:
            lines.append(f"  {v}")
    return "\n".join(lines)


def format_compare(rows: list[CompareRow]) -> str:
    lines: list[str] = []
    lines.append("=" * 110)
    lines.append(" 策略对比 · 固定批次 (fixed-batch) vs 健康可用数滚动 (healthy-rolling)")
    lines.append("=" * 110)
    lines.append(
        _table(
            ["SCENARIO", "STRATEGY", "STATUS", "TICKS", "EFF", "RB", "BLK",
             "RETRY", "MAXMAINT", "MINHSRV", "RISKT", "VIOL", "BLOCKER", "HASH"],
            [
                [
                    r.scenario, r.strategy, r.status, r.ticks, r.effective,
                    r.rolled_back, r.blocked, r.retries, r.max_maint,
                    r.min_healthy_serving, r.capacity_risk_ticks,
                    r.invariant_violations, r.blocker or "-", r.trace_hash,
                ]
                for r in rows
            ],
        )
    )
    lines.append("")
    lines.append(
        "legend: TICKS=virtual time to settle; EFF=loaded target; RB=probe-verified "
        "rollback; BLK=blocked by earlier blocker; MAXMAINT=max replicas observed in "
        "maintenance in one group (must stay < group size); MINHSRV=min healthy "
        "serving replicas in any group/tick; RISKT=ticks with healthy serving below "
        "reserve; VIOL=maintenance-all-at-once invariant violations."
    )

    # Scenario-level insight for state-delay.
    sd = {r.strategy: r for r in rows if r.scenario == "state-delay"}
    if "fixed" in sd and "rolling" in sd:
        f, ro = sd["fixed"], sd["rolling"]
        delta = f.ticks - ro.ticks
        lines.append("")
        lines.append("-- state-delay verdict --------------------------------------------")
        lines.append(
            f"  fixed-batch : {f.ticks} ticks, capacity-risk ticks={f.capacity_risk_ticks}, "
            f"min healthy serving={f.min_healthy_serving}"
        )
        lines.append(
            f"  rolling     : {ro.ticks} ticks, capacity-risk ticks={ro.capacity_risk_ticks}, "
            f"min healthy serving={ro.min_healthy_serving}"
        )
        if delta > 0:
            lines.append(
                f"  => healthy-rolling settles {delta} ticks earlier "
                f"({delta / max(1, f.ticks):.0%} less virtual time) because freed "
                f"slots are refilled immediately instead of waiting for the batch "
                f"straggler; it also shrinks its window from probe health."
            )
        elif delta < 0:
            lines.append(f"  => fixed-batch is {-delta} ticks faster on this script.")
        else:
            lines.append("  => both strategies settle in the same number of ticks.")
    rj = {r.strategy: r for r in rows if r.scenario == "reject-load"}
    if "fixed" in rj and "rolling" in rj:
        lines.append("")
        lines.append("-- reject-load verdict --------------------------------------------")
        for name in ("fixed", "rolling"):
            r = rj[name]
            lines.append(
                f"  {name:<8}: status={r.status} blocker={r.blocker} "
                f"ticks={r.ticks} rolled_back={r.rolled_back} blocked_groups_instances={r.blocked}"
            )
        lines.append(
            "  => both strategies rely on probe-confirmed load state (not the ACK), "
            "exhaust retries, roll back the bad instance, and name the same blocker."
        )
    return "\n".join(lines)


def format_rerun_check(info: dict[str, Any]) -> str:
    lines = [
        "=" * 78,
        " 重跑校验 · deterministic rerun check",
        "=" * 78,
        f"scenario={info['scenario']} strategy={info['strategy']}",
        f"run #1 trace hash: {info['run1_hash']}",
        f"run #2 trace hash: {info['run2_hash']}",
        f"events per run   : {info['events']}",
        f"status           : {info['status']} (ticks={info['ticks']})",
        f"blocker(s)       : {', '.join(info['blockers']) or '-'}",
        f"traces identical : {'YES' if info['traces_identical'] else 'NO'}",
    ]
    if info["traces_identical"]:
        lines.append("RESULT: PASS — the scenario is rerunnable and byte-stable.")
    else:
        lines.append("RESULT: FAIL — two runs diverged.")
    return "\n".join(lines)
