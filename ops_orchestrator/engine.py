"""The orchestration engine.

Tick loop (virtual clock, deterministic):

1. agents step their command queues and resolve scripted load effects;
2. probes poll actual agent state;
3. reconcile drives the per-instance FSM **from observed effect** --
   ACKs alone never advance "loading" to "effective";
4. the strategy proposes admissions and the safety gate enforces the
   per-replica-group maintenance cap;
5. snapshots record maintenance/health capacity for the comparison.

A hard failure after an exhausted retry budget is rolled back with
probe-verified restore, then the failing instance is registered as the
blocker and every later replica group is marked BLOCKED.  The blocker
record carries the exact instance id, group and evidence used by the CLI
report.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from .model import (
    ACTIVE_PHASES,
    Blocker,
    CommandKind,
    Event,
    GroupMetric,
    Health,
    Instance,
    InstanceResult,
    Phase,
    ProbeObservation,
    TERMINAL_PHASES,
    ConfigSpec,
)
from .sim import AgentFleet, BehaviorSpec
from .sources import Inventory
from .strategy import Strategy


@dataclass
class OrchestratorConfig:
    max_ticks: int = 120
    max_load_attempts: int = 2
    effect_timeout: int = 25
    rollback_timeout: int = 15
    min_available: int = 1
    block_later_groups: bool = True


@dataclass
class Runtime:
    inst: Instance
    phase: Phase = Phase.PENDING
    target_version: str | None = None
    target_value: str | None = None
    old_version: str = ""
    old_value: str = ""
    load_attempts: int = 0
    load_sent_tick: int | None = None
    rollback_sent_tick: int | None = None
    admitted_tick: int | None = None
    effective_tick: int | None = None
    settled_tick: int | None = None
    last_error: str | None = None
    failure_reason: str | None = None
    failure_evidence: str | None = None


@dataclass
class RunResult:
    scenario: str
    strategy: str
    status: str
    ticks_elapsed: int
    target: dict[str, Any]
    scope: dict[str, str]
    totals: dict[str, int]
    groups: list[dict[str, Any]]
    instances: list[dict[str, Any]]
    blockers: list[dict[str, Any]]
    events: list[dict[str, Any]]
    metrics: dict[str, Any]
    trace_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "strategy": self.strategy,
            "status": self.status,
            "ticks_elapsed": self.ticks_elapsed,
            "target": self.target,
            "scope": self.scope,
            "totals": self.totals,
            "groups": self.groups,
            "instances": self.instances,
            "blockers": self.blockers,
            "metrics": self.metrics,
            "trace_hash": self.trace_hash,
            "events": self.events,
        }


class Orchestrator:
    def __init__(
        self,
        inventory: Inventory,
        target: ConfigSpec,
        behaviors: dict[str, BehaviorSpec],
        strategy: Strategy,
        config: OrchestratorConfig | None = None,
        scenario_name: str = "custom",
    ):
        self.inventory = inventory
        self.target = target
        self.cfg = config or OrchestratorConfig()
        self.strategy = strategy
        self.scenario_name = scenario_name

        self.scope_instances = inventory.in_scope(target.scope)
        if not self.scope_instances:
            raise ValueError(f"scope {target.scope} matches no inventory instances")
        self.group_order = inventory.groups(target.scope)
        self.group_members: dict[str, list[Instance]] = {
            g: [i for i in self.scope_instances if i.group == g]
            for g in self.group_order
        }

        self.fleet = AgentFleet(inventory, behaviors)
        self.runtimes: dict[str, Runtime] = {
            inst.id: Runtime(
                inst=inst,
                old_version=inst.current_version,
                old_value=inst.current_value,
                target_version=target.target_version,
                target_value=target.target_value,
            )
            for inst in self.scope_instances
        }

        self.events: list[Event] = []
        self.observations: dict[str, ProbeObservation] = {}
        self.blockers: list[Blocker] = []
        self.invariant_violations: list[dict[str, Any]] = []
        self.risk_events: list[dict[str, Any]] = []
        self.group_metrics: dict[str, GroupMetric] = {
            g: GroupMetric(group=g, size=len(members))
            for g, members in self.group_members.items()
        }
        self.snapshots: list[dict[str, Any]] = []
        self.probe_polls = 0
        self.retries = 0
        self.queue_peak = 0
        self.tick = 0

    # ------------------------------------------------------------------ utils
    def emit(self, kind: str, message: str, instance_id: str | None = None,
             group: str | None = None, **fields: Any) -> Event:
        event = Event(
            tick=self.tick, kind=kind, message=message,
            instance_id=instance_id, group=group, fields=fields,
        )
        self.events.append(event)
        return event

    def active_group(self) -> str | None:
        """First scope group that still has a non-terminal runtime."""
        for g in self.group_order:
            if any(
                self.runtimes[inst.id].phase not in TERMINAL_PHASES
                for inst in self.group_members[g]
            ):
                return g
        return None

    def group_busy(self, group: str) -> int:
        return sum(
            1
            for inst in self.group_members[group]
            if self.runtimes[inst.id].phase in ACTIVE_PHASES
        )

    def gate_can_admit(self, inst: Instance) -> tuple[bool, str]:
        """Hard invariant: never drain a whole replica group."""
        slots = len(self.group_members[inst.group]) - self.cfg.min_available
        if self.group_busy(inst.group) >= slots:
            return False, (
                f"maintenance_cap:{inst.group}="
                f"{self.group_busy(inst.group)}/{slots}"
            )
        return True, "ok"

    def _enqueue(self, iid: str, kind: CommandKind, payload: dict) -> None:
        self.fleet.enqueue(iid, kind, payload, self.tick)

    # ------------------------------------------------------------------- run
    def run(self) -> RunResult:
        self.emit(
            "run_started",
            f"scenario={self.scenario_name} strategy={self.strategy.name} "
            f"target={self.target.target_version} scope={self.target.scope} "
            f"groups={self.group_order}",
            fields={
                "scenario": self.scenario_name,
                "strategy": self.strategy.name,
                "target_version": self.target.target_version,
                "scope": self.target.scope,
                "groups": self.group_order,
            },
        )

        for tick in range(self.cfg.max_ticks + 1):
            self.tick = tick
            self.fleet.step(tick, self.events)
            self.observations = self.fleet.poll(tick)
            self.probe_polls += 1

            self.reconcile(tick)
            self.schedule(tick)
            self.snapshot(tick)

            self.queue_peak = max(self.queue_peak, self.fleet.queue_depth())

            if all(rt.phase in TERMINAL_PHASES for rt in self.runtimes.values()):
                break

        status = self._final_status()
        return self._build_result(status)

    def _final_status(self) -> str:
        if any(rt.phase not in TERMINAL_PHASES for rt in self.runtimes.values()):
            return "timeout"
        if self.blockers:
            return "blocked"
        return "effective"

    # -------------------------------------------------------------- reconcile
    def reconcile(self, tick: int) -> None:
        for iid, rt in self.runtimes.items():
            obs = self.observations.get(iid)
            if rt.phase == Phase.MAINT_ENTERING:
                if obs is not None and obs.maintenance:
                    rt.phase = Phase.LOADING
                    rt.load_attempts += 1
                    rt.load_sent_tick = tick
                    self._enqueue(
                        iid,
                        CommandKind.LOAD,
                        {"version": rt.target_version, "value": rt.target_value},
                    )
                    self.emit(
                        "load_dispatched",
                        f"{iid} maintenance confirmed by probe; load command "
                        f"sent for {rt.target_version} (attempt {rt.load_attempts})",
                        instance_id=iid, group=rt.inst.group,
                        attempt=rt.load_attempts,
                        command_kind=CommandKind.LOAD.value,
                    )
                # else: wait for the maintenance effect to be observed

            elif rt.phase == Phase.LOADING:
                if obs is None:
                    continue
                if (
                    obs.loaded_version == rt.target_version
                    and obs.loaded_value == rt.target_value
                    and obs.load_state == "applied"
                ):
                    rt.phase = Phase.EXITING
                    rt.effective_tick = tick
                    self._enqueue(iid, CommandKind.MAINT_OFF, {})
                    self.emit(
                        "config_effective_confirmed",
                        f"{iid} probe confirms ACTUAL loaded value "
                        f"{rt.target_version}={rt.target_value}; "
                        f"command ACK alone was not sufficient",
                        instance_id=iid, group=rt.inst.group,
                        version=rt.target_version,
                        attempts=rt.load_attempts,
                        ack_to_effect_ticks=(
                            tick - (rt.load_sent_tick or tick)
                        ),
                    )
                elif obs.load_state == "rejected":
                    rt.last_error = obs.last_error
                    if rt.load_attempts < self.cfg.max_load_attempts:
                        rt.load_attempts += 1
                        rt.load_sent_tick = tick
                        self.retries += 1
                        self._enqueue(
                            iid,
                            CommandKind.LOAD,
                            {"version": rt.target_version, "value": rt.target_value},
                        )
                        self.emit(
                            "load_retry_scheduled",
                            f"{iid} load rejected by agent/probe; retrying "
                            f"attempt {rt.load_attempts} after actual rejection",
                            instance_id=iid, group=rt.inst.group,
                            attempt=rt.load_attempts,
                            error=obs.last_error,
                        )
                    else:
                        self.begin_rollback(
                            rt, tick,
                            reason="load_rejected",
                            evidence=(
                                f"agent accepted the command but the loader "
                                f"rejected {rt.target_version}; last error: "
                                f"{obs.last_error}"
                            ),
                        )
                elif tick - (rt.load_sent_tick or tick) > self.cfg.effect_timeout:
                    self.begin_rollback(
                        rt, tick,
                        reason="effect_timeout",
                        evidence=(
                            f"command was acked but probe still reports "
                            f"loaded={obs.loaded_version} "
                            f"value={obs.loaded_value} state={obs.load_state} "
                            f"after {self.cfg.effect_timeout} ticks "
                            f"(sent at t={rt.load_sent_tick})"
                        ),
                    )

            elif rt.phase == Phase.EXITING:
                if obs is not None and not obs.maintenance:
                    rt.phase = Phase.DONE
                    rt.settled_tick = tick
                    self.emit(
                        "instance_done",
                        f"{iid} rotation complete and instance returned to "
                        f"service on {rt.target_version}",
                        instance_id=iid, group=rt.inst.group,
                        effective_tick=rt.effective_tick,
                        settled_tick=tick,
                    )

            elif rt.phase == Phase.ROLLBACK_LOADING:
                if obs is None:
                    continue
                if (
                    obs.loaded_version == rt.old_version
                    and obs.loaded_value == rt.old_value
                ):
                    rt.phase = Phase.ROLLBACK_EXITING
                    self._enqueue(iid, CommandKind.MAINT_OFF, {})
                    self.emit(
                        "rollback_effective_confirmed",
                        f"{iid} probe confirms rollback to actual "
                        f"{rt.old_version}={rt.old_value}",
                        instance_id=iid, group=rt.inst.group,
                        restored_version=rt.old_version,
                    )
                elif tick - (rt.rollback_sent_tick or tick) > self.cfg.rollback_timeout:
                    rt.phase = Phase.FAILED
                    rt.settled_tick = tick
                    self.register_blocker(
                        rt, tick,
                        reason="rollback_failed",
                        evidence=(
                            f"restore command sent but probe never confirmed "
                            f"{rt.old_version}; last loaded="
                            f"{obs.loaded_version}"
                        ),
                    )

            elif rt.phase == Phase.ROLLBACK_EXITING:
                if obs is not None and not obs.maintenance:
                    rt.phase = Phase.ROLLED_BACK
                    rt.settled_tick = tick
                    self.emit(
                        "instance_rolled_back",
                        f"{iid} rolled back to {rt.old_version} and exited "
                        f"maintenance",
                        instance_id=iid, group=rt.inst.group,
                    )
                    self.register_blocker(
                        rt, tick,
                        reason=rt.failure_reason or "load_failed",
                        evidence=rt.failure_evidence or "load did not converge",
                    )

    def begin_rollback(
        self, rt: Runtime, tick: int, reason: str, evidence: str
    ) -> None:
        rt.phase = Phase.ROLLBACK_LOADING
        rt.rollback_sent_tick = tick
        rt.failure_reason = reason
        rt.failure_evidence = evidence
        rt.last_error = evidence
        self._enqueue(
            rt.inst.id,
            CommandKind.RESTORE,
            {"version": rt.old_version, "value": rt.old_value},
        )
        self.emit(
            "rollback_dispatched",
            f"{rt.inst.id} initiating probe-verified rollback "
            f"({reason}); restore -> {rt.old_version}",
            instance_id=rt.inst.id, group=rt.inst.group,
            reason=reason, evidence=evidence, attempts=rt.load_attempts,
        )

    def register_blocker(
        self, rt: Runtime, tick: int, reason: str, evidence: str
    ) -> None:
        if any(b.instance_id == rt.inst.id for b in self.blockers):
            return
        gidx = self.group_order.index(rt.inst.group)
        blocked_groups = self.group_order[gidx + 1 :]
        blocked_instances: list[str] = []
        for g in blocked_groups:
            for inst in self.group_members[g]:
                other = self.runtimes[inst.id]
                if other.phase == Phase.PENDING:
                    other.phase = Phase.BLOCKED
                    blocked_instances.append(inst.id)
                    self.emit(
                        "instance_blocked",
                        f"{inst.id} ({g}) marked BLOCKED: blocker "
                        f"{rt.inst.id} in group {rt.inst.group} halted "
                        f"subsequent group {g}",
                        instance_id=inst.id, group=g,
                        blocked_by=rt.inst.id, blocker_group=rt.inst.group,
                    )
            self.emit(
                "group_blocked",
                f"group {g} will not enter rotation: blocked by "
                f"{rt.inst.id} [{rt.inst.group}] ({reason})",
                group=g, blocked_by=rt.inst.id, reason=reason,
                members=[i.id for i in self.group_members[g]],
            )

        blocker = Blocker(
            instance_id=rt.inst.id,
            group=rt.inst.group,
            reason=reason,
            evidence=evidence,
            tick=tick,
            attempts=rt.load_attempts,
            blocked_groups=list(blocked_groups),
            blocked_instances=blocked_instances,
        )
        self.blockers.append(blocker)
        self.emit(
            "blocker_declared",
            blocker.banner().replace("\n", " | "),
            instance_id=rt.inst.id, group=rt.inst.group,
            reason=reason, evidence=evidence, tick=tick,
            blocked_groups=blocked_groups, blocked_instances=blocked_instances,
        )

    # -------------------------------------------------------------- scheduling
    def schedule(self, tick: int) -> None:
        candidates = self.strategy.select(self)
        for iid in candidates:
            rt = self.runtimes.get(iid)
            if rt is None or rt.phase != Phase.PENDING:
                continue
            allowed, why = self.gate_can_admit(rt.inst)
            if not allowed:
                self.emit(
                    "admission_deferred",
                    f"{iid} admission deferred by safety gate: {why}",
                    instance_id=iid, group=rt.inst.group, reason=why,
                )
                continue
            obs = self.observations.get(iid)
            if obs is not None and obs.health != Health.HEALTHY:
                self.risk_events.append(
                    {
                        "tick": tick,
                        "instance_id": iid,
                        "group": rt.inst.group,
                        "kind": "admitted_with_health=" + obs.health.value,
                    }
                )
                self.group_metrics[rt.inst.group].risk_events += 1
                self.emit(
                    "risk_admit_unhealthy",
                    f"RISK: {iid} admitted while probe health="
                    f"{obs.health.value} (strategy={self.strategy.name})",
                    instance_id=iid, group=rt.inst.group,
                    health=obs.health.value,
                )
            rt.phase = Phase.MAINT_ENTERING
            rt.admitted_tick = tick
            self._enqueue(iid, CommandKind.MAINT_ON, {})
            self.emit(
                "instance_admitted",
                f"{iid} admitted into maintenance via {self.strategy.name}; "
                f"maint_on queued (group {rt.inst.group}, "
                f"busy={self.group_busy(rt.inst.group)})",
                instance_id=iid, group=rt.inst.group,
                strategy=self.strategy.name,
            )

    # --------------------------------------------------------------- snapshots
    def snapshot(self, tick: int) -> None:
        for g, members in self.group_members.items():
            metric = self.group_metrics[g]
            obs_maint = 0
            healthy_serving = 0
            for inst in members:
                obs = self.observations.get(inst.id)
                if obs is None:
                    continue
                if obs.maintenance:
                    obs_maint += 1
                if obs.health == Health.HEALTHY and not obs.maintenance:
                    healthy_serving += 1
            metric.max_maintenance_observed = max(
                metric.max_maintenance_observed, obs_maint
            )
            if tick == 0 or metric.min_healthy_serving == 0:
                metric.min_healthy_serving = healthy_serving
            else:
                metric.min_healthy_serving = min(
                    metric.min_healthy_serving, healthy_serving
                )
            self.snapshots.append(
                {
                    "tick": tick,
                    "group": g,
                    "observed_maintenance": obs_maint,
                    "healthy_serving": healthy_serving,
                }
            )
            if obs_maint > len(members) - self.cfg.min_available:
                self.invariant_violations.append(
                    {
                        "tick": tick,
                        "group": g,
                        "observed_maintenance": obs_maint,
                        "group_size": len(members),
                        "rule": "at least one replica must stay out of maintenance",
                    }
                )
            if healthy_serving < self.cfg.min_available:
                # Capacity-risk tick: fewer healthy serving replicas than the
                # required reserve (the group is one maintenance step away
                # from losing its last healthy server).
                metric.risk_events += 1

    # ----------------------------------------------------------------- result
    def _build_result(self, status: str) -> RunResult:
        totals = {
            Phase.DONE.value: 0,
            Phase.ROLLED_BACK.value: 0,
            Phase.BLOCKED.value: 0,
            Phase.FAILED.value: 0,
            "active": 0,
            "pending": 0,
        }
        instance_results: list[InstanceResult] = []
        for iid in self.scope_ids_ordered():
            rt = self.runtimes[iid]
            totals[rt.phase.value] = totals.get(rt.phase.value, 0) + 1
            if rt.phase not in TERMINAL_PHASES:
                totals["active" if rt.phase in ACTIVE_PHASES else "pending"] += 1
            gm = self.group_metrics[rt.inst.group]
            if rt.phase == Phase.DONE:
                gm.effective += 1
            elif rt.phase == Phase.ROLLED_BACK:
                gm.rolled_back += 1
            elif rt.phase == Phase.BLOCKED:
                gm.blocked += 1
            instance_results.append(
                InstanceResult(
                    instance_id=iid,
                    group=rt.inst.group,
                    phase=rt.phase.value,
                    final_loaded_version=self._final_loaded(iid),
                    final_loaded_value=self._final_loaded_value(iid),
                    load_attempts=rt.load_attempts,
                    admitted_tick=rt.admitted_tick,
                    effective_tick=rt.effective_tick,
                    settled_tick=rt.settled_tick,
                    last_error=rt.last_error,
                ).to_dict()
            )

        max_maint_global = max(
            (s["observed_maintenance"] for s in self.snapshots), default=0
        )
        min_healthy_global = min(
            (s["healthy_serving"] for s in self.snapshots), default=0
        )
        event_dicts = [e.to_dict() for e in self.events]
        trace_hash = hashlib.sha256(
            json.dumps(
                event_dicts, sort_keys=True, ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()[:16]

        metrics = {
            "ticks_run": self.tick,
            "probe_polls": self.probe_polls,
            "commands_enqueued": len(self.fleet.commands),
            "load_retries": self.retries,
            "queue_peak_depth": self.queue_peak,
            "max_concurrent_maintenance_global": max_maint_global,
            "min_healthy_serving_global": min_healthy_global,
            "invariant_violations": self.invariant_violations,
            "risk_events": self.risk_events,
            "capacity_risk_ticks": sum(
                1 for s in self.snapshots
                if s["healthy_serving"] < self.cfg.min_available
            ),
            "snapshots": self.snapshots,
        }
        return RunResult(
            scenario=self.scenario_name,
            strategy=self.strategy.name,
            status=status,
            ticks_elapsed=self.tick,
            target=self.target.to_dict(),
            scope=dict(self.target.scope),
            totals=totals,
            groups=[m.to_dict() for m in self.group_metrics.values()],
            instances=instance_results,
            blockers=[dataclass_asdict_blocker(b) for b in self.blockers],
            events=event_dicts,
            metrics=metrics,
            trace_hash=trace_hash,
        )

    def scope_ids_ordered(self) -> list[str]:
        return [i.id for g in self.group_order for i in self.group_members[g]]

    def _final_loaded(self, iid: str) -> str | None:
        agent = self.fleet.agents[iid]
        return agent.loaded_version

    def _final_loaded_value(self, iid: str) -> str | None:
        return self.fleet.agents[iid].loaded_value


def dataclass_asdict_blocker(b: Blocker) -> dict[str, Any]:
    return {
        "instance_id": b.instance_id,
        "group": b.group,
        "reason": b.reason,
        "evidence": b.evidence,
        "tick": b.tick,
        "attempts": b.attempts,
        "blocked_groups": b.blocked_groups,
        "blocked_instances": b.blocked_instances,
        "banner": b.banner(),
    }
