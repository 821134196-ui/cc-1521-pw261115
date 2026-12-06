"""Core domain model: inventory, probes, commands, runtime state."""
from __future__ import annotations

import dataclasses
import enum
from typing import Any


class Health(str, enum.Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


class Phase(str, enum.Enum):
    """Per-instance rollout lifecycle.

    The engine only advances a phase when a probe observation proves the
    corresponding effect (maintenance flag, loaded config version/value).
    """

    PENDING = "pending"
    MAINT_ENTERING = "maint_entering"      # maint_on queued/sent, awaiting probe True
    LOADING = "loading"                    # load dispatched, awaiting target value
    EXITING = "exiting"                    # target confirmed; maint_off sent
    DONE = "done"                          # target loaded AND maintenance cleared
    ROLLBACK_LOADING = "rollback_loading"  # restore dispatched, awaiting old value
    ROLLBACK_EXITING = "rollback_exiting"  # old value confirmed; maint_off sent
    ROLLED_BACK = "rolled_back"            # restored AND maintenance cleared
    FAILED = "failed"                      # rollback itself could not be confirmed
    BLOCKED = "blocked"                    # never started because a prior group blocked


TERMINAL_PHASES = {
    Phase.DONE, Phase.ROLLED_BACK, Phase.FAILED, Phase.BLOCKED,
}
ACTIVE_PHASES = {
    Phase.MAINT_ENTERING,
    Phase.LOADING,
    Phase.EXITING,
    Phase.ROLLBACK_LOADING,
    Phase.ROLLBACK_EXITING,
}


class CommandKind(str, enum.Enum):
    MAINT_ON = "maint_on"
    MAINT_OFF = "maint_off"
    LOAD = "load_config"
    RESTORE = "restore_config"


@dataclasses.dataclass(frozen=True)
class Instance:
    """Static topology record coming from the inventory source."""

    id: str
    group: str
    role: str
    zone: str
    agent_version: str
    tags: dict[str, str]
    current_version: str   # config version the instance starts with
    current_value: str    # config value the instance starts with

    def matches_scope(self, scope: dict[str, str]) -> bool:
        return all(self.tags.get(k) == v for k, v in scope.items())


@dataclasses.dataclass(frozen=True)
class ConfigSpec:
    name: str
    target_version: str
    target_value: str
    scope: dict[str, str]

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class ProbeObservation:
    """What a probe reports about one instance at one tick."""

    instance_id: str
    tick: int
    health: Health
    loaded_version: str | None
    loaded_value: str | None
    maintenance: bool
    load_state: str = "idle"   # idle | pending | applied | rejected
    last_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        d = dataclasses.asdict(self)
        d["health"] = self.health.value
        return d


@dataclasses.dataclass
class Command:
    """A command sitting in / flowing through an instance queue."""

    id: str
    instance_id: str
    kind: CommandKind
    payload: dict[str, Any]
    seq: int
    queued_tick: int
    sent_tick: int | None = None
    acked_tick: int | None = None
    status: str = "queued"  # queued | acked

    def to_dict(self) -> dict[str, Any]:
        d = dataclasses.asdict(self)
        d["kind"] = self.kind.value
        return d


@dataclasses.dataclass
class Event:
    tick: int
    kind: str
    message: str
    instance_id: str | None = None
    group: str | None = None
    fields: dict[str, Any] = dataclasses.field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tick": self.tick,
            "kind": self.kind,
            "message": self.message,
            "instance_id": self.instance_id,
            "group": self.group,
            "fields": self.fields,
        }


@dataclasses.dataclass
class Blocker:
    """The exact instance that stopped progression into later groups."""

    instance_id: str
    group: str
    reason: str
    evidence: str
    tick: int
    attempts: int
    blocked_groups: list[str]
    blocked_instances: list[str]

    def banner(self) -> str:
        groups = ", ".join(self.blocked_groups) or "(none)"
        return (
            f"BLOCKER {self.instance_id} [group={self.group}] "
            f"at t={self.tick} reason={self.reason} attempts={self.attempts}\n"
            f"  evidence: {self.evidence}\n"
            f"  blocked subsequent groups: {groups}"
        )


@dataclasses.dataclass
class InstanceResult:
    instance_id: str
    group: str
    phase: str
    final_loaded_version: str | None
    final_loaded_value: str | None
    load_attempts: int
    admitted_tick: int | None
    effective_tick: int | None
    settled_tick: int | None
    last_error: str | None

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class GroupMetric:
    group: str
    size: int
    effective: int = 0
    rolled_back: int = 0
    blocked: int = 0
    max_maintenance_observed: int = 0
    min_healthy_serving: int = 0
    risk_events: int = 0

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)
