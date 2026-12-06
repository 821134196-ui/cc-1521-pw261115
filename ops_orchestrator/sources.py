"""Collection sources: inventory topology and probe observations.

The orchestrator collects service instances from TWO sources and reconciles
them:

* :class:`InventorySource` reads the static inventory (what should exist:
  id, replica group, tags, starting config).
* :class:`ProbeSource` yields live observations (health, actually loaded
  config version/value, maintenance flag, load error).

Instances only in the inventory are reported as probe-missing; probe ids
not in the inventory are reported as orphan probes.  Neither source is
trusted alone for rollout decisions.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .model import Health, Instance, ProbeObservation

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INVENTORY = REPO_ROOT / "fixtures" / "inventory.json"
DEFAULT_PROBES = REPO_ROOT / "fixtures" / "probes.json"


@dataclass
class Inventory:
    scope: dict[str, str]
    config: dict[str, str]
    instances: list[Instance]
    group_order: list[str]

    def in_scope(self, scope: dict[str, str] | None = None) -> list[Instance]:
        selector = scope if scope is not None else self.scope
        return [i for i in self.instances if i.matches_scope(selector)]

    def groups(self, scope: dict[str, str] | None = None) -> list[str]:
        seen: list[str] = []
        for inst in self.in_scope(scope):
            if inst.group not in seen:
                seen.append(inst.group)
        # Preserve explicit inventory group order, fall back to discovery.
        ordered = [g for g in self.group_order if g in seen]
        ordered.extend(g for g in seen if g not in ordered)
        return ordered


class InventorySource:
    """Loads inventory JSON (the shipped fixture or a user-supplied file)."""

    def __init__(self, path: str | Path = DEFAULT_INVENTORY):
        self.path = Path(path)

    def load(self) -> Inventory:
        data = json.loads(self.path.read_text(encoding="utf-8"))
        instances: list[Instance] = []
        group_order: list[str] = []
        for group_entry in data["groups"]:
            group = group_entry["group"]
            if group not in group_order:
                group_order.append(group)
            for raw in group_entry["instances"]:
                instances.append(
                    Instance(
                        id=raw["id"],
                        group=group,
                        role=raw.get("role", "unknown"),
                        zone=raw.get("zone", "unknown"),
                        agent_version=raw.get("agent_version", "unknown"),
                        tags=dict(raw.get("tags", {})),
                        current_version=raw["config_version"],
                        current_value=raw["config_value"],
                    )
                )
        return Inventory(
            scope=dict(data.get("scope", {})),
            config=dict(data.get("config", {})),
            instances=instances,
            group_order=group_order,
        )


class StaticProbeSource:
    """Reads a probe snapshot JSON (used by the ``collect`` command)."""

    def __init__(self, path: str | Path = DEFAULT_PROBES):
        self.path = Path(path)

    def poll(self, tick: int = 0) -> dict[str, ProbeObservation]:
        data = json.loads(self.path.read_text(encoding="utf-8"))
        out: dict[str, ProbeObservation] = {}
        for raw in data.get("probes", []):
            obs = ProbeObservation(
                instance_id=raw["instance_id"],
                tick=int(raw.get("observed_tick", tick)),
                health=Health(raw.get("health", Health.UNKNOWN.value)),
                loaded_version=raw.get("loaded_version"),
                loaded_value=raw.get("loaded_value"),
                maintenance=bool(raw.get("maintenance", False)),
                load_state=raw.get("load_state", "idle"),
                last_error=raw.get("last_error"),
            )
            out[obs.instance_id] = obs
        return out

    def orphan_probe_ids(self) -> list[str]:
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return [p["instance_id"] for p in data.get("orphan_probes", [])]


@dataclass
class CollectionReport:
    rows: list[dict[str, Any]] = field(default_factory=list)
    matched: list[str] = field(default_factory=list)
    probe_missing: list[str] = field(default_factory=list)
    orphan_probes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "matched": self.matched,
            "probe_missing": self.probe_missing,
            "orphan_probes": self.orphan_probes,
            "rows": self.rows,
        }


def collect_instances(
    inventory_path: str | Path = DEFAULT_INVENTORY,
    probe_path: str | Path = DEFAULT_PROBES,
) -> tuple[Inventory, CollectionReport]:
    """Merge inventory + probe snapshot into one collection report."""
    inv = InventorySource(inventory_path).load()
    probe_src = StaticProbeSource(probe_path)
    observations = probe_src.poll()
    orphan_declared = probe_src.orphan_probe_ids()

    report = CollectionReport()
    inventory_ids = {i.id for i in inv.instances}
    for inst in inv.instances:
        obs = observations.get(inst.id)
        if obs is None:
            report.probe_missing.append(inst.id)
            health = Health.UNKNOWN
            loaded_version = inst.current_version
            loaded_value = inst.current_value
            maintenance = False
            load_state = "no_probe"
            last_error = "probe source returned no observation"
        else:
            report.matched.append(inst.id)
            health = obs.health
            loaded_version = obs.loaded_version
            loaded_value = obs.loaded_value
            maintenance = obs.maintenance
            load_state = obs.load_state
            last_error = obs.last_error
        report.rows.append(
            {
                "instance_id": inst.id,
                "group": inst.group,
                "role": inst.role,
                "zone": inst.zone,
                "agent_version": inst.agent_version,
                "inventory_config": inst.current_version,
                "probe_health": health.value,
                "probe_loaded_version": loaded_version,
                "probe_loaded_value": loaded_value,
                "maintenance": maintenance,
                "load_state": load_state,
                "last_error": last_error,
                "source": "inventory+probe" if obs is not None else "inventory_only",
            }
        )
    # Probes whose id is absent from inventory (or declared as orphans).
    seen = set(observations)
    for pid in orphan_declared:
        if pid not in inventory_ids and pid not in report.orphan_probes:
            report.orphan_probes.append(pid)
    for pid in observations:
        if pid not in inventory_ids and pid not in report.orphan_probes:
            report.orphan_probes.append(pid)
    return inv, report
