"""Rollout scheduling strategies.

Both strategies propose the next instances to admit; the engine remains the
single place that enforces the hard safety invariant (a replica group may
never have every replica in maintenance at once).

* :class:`FixedBatchStrategy` — rigid batches of ``batch_size`` in inventory
  order.  A batch is a barrier: the next batch is not proposed until every
  member of the current batch is terminal.  It does not look at live probe
  health when picking candidates.
* :class:`HealthyRollingStrategy` — a continuous rolling window whose size is
  derived from the number of *currently healthy* replicas reported by probes
  minus the required available reserve.  Freed slots are refilled immediately
  and unhealthy candidates are deferred until probes prove them healthy.
"""
from __future__ import annotations

from typing import Any, Protocol

from .model import ACTIVE_PHASES, Health, Phase, TERMINAL_PHASES


class Strategy(Protocol):
    name: str

    def select(self, engine: Any) -> list[str]:
        """Return instance ids the strategy wants admitted this tick, in order."""
        ...


class FixedBatchStrategy:
    name = "fixed-batch"

    def __init__(self, batch_size: int = 2):
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self.batch_size = batch_size
        self.batch: list[str] | None = None

    def select(self, engine: Any) -> list[str]:
        group = engine.active_group()
        if group is None:
            return []
        members = engine.group_members[group]
        runtimes = engine.runtimes

        # Continue / close the current barrier batch.
        if self.batch is not None:
            pending_members = [
                iid for iid in self.batch if runtimes[iid].phase == Phase.PENDING
            ]
            if pending_members:
                # Members the safety gate could not admit yet.
                return pending_members
            if all(runtimes[iid].phase in TERMINAL_PHASES for iid in self.batch):
                self.batch = None  # batch barrier released -> fall through
            else:
                return []  # wait for the slowest member of the batch

        candidates = [
            inst.id
            for inst in members
            if runtimes[inst.id].phase == Phase.PENDING
        ][: self.batch_size]
        if candidates:
            self.batch = candidates
            engine.emit(
                "batch_opened",
                f"fixed batch of {len(candidates)} opened in {group}: "
                f"{', '.join(candidates)}",
                group=group,
                fields={"batch": candidates, "batch_size": self.batch_size},
            )
        return candidates


class HealthyRollingStrategy:
    name = "healthy-rolling"

    def __init__(self, min_available: int = 1, require_healthy: bool = True):
        if min_available < 1:
            raise ValueError("min_available must be >= 1 (whole group must not drain)")
        self.min_available = min_available
        self.require_healthy = require_healthy

    def select(self, engine: Any) -> list[str]:
        group = engine.active_group()
        if group is None:
            return []
        members = engine.group_members[group]
        runtimes = engine.runtimes
        observations = engine.observations

        healthy = sum(
            1
            for inst in members
            if (obs := observations.get(inst.id)) is not None
            and obs.health == Health.HEALTHY
        )
        window = max(0, healthy - self.min_available)
        busy = sum(
            1 for inst in members if runtimes[inst.id].phase in ACTIVE_PHASES
        )

        candidates: list[str] = []
        admitted = 0
        skipped_unhealthy: list[str] = []
        for inst in members:
            rt = runtimes[inst.id]
            if rt.phase != Phase.PENDING:
                continue
            obs = observations.get(inst.id)
            if self.require_healthy and (obs is None or obs.health != Health.HEALTHY):
                skipped_unhealthy.append(inst.id)
                continue
            if busy + admitted >= window:
                break
            candidates.append(inst.id)
            admitted += 1

        if skipped_unhealthy:
            engine.emit(
                "rolling_skip_unhealthy",
                f"rolling window in {group} defers unhealthy instances: "
                f"{', '.join(skipped_unhealthy)} "
                f"(healthy={healthy}, reserve={self.min_available}, window={window})",
                group=group,
                fields={
                    "skipped": skipped_unhealthy,
                    "healthy": healthy,
                    "window": window,
                },
            )
        return candidates


def build_strategy(name: str, batch_size: int = 2, min_available: int = 1) -> Strategy:
    key = name.lower().replace("_", "-")
    if key in ("fixed", "fixed-batch", "batch"):
        return FixedBatchStrategy(batch_size=batch_size)
    if key in ("rolling", "healthy", "healthy-rolling", "healthy_rolling"):
        return HealthyRollingStrategy(min_available=min_available)
    raise ValueError(
        f"unknown strategy {name!r}; expected 'fixed' or 'rolling'"
    )
