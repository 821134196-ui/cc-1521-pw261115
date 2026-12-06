"""Deterministic simulated agent fleet + probe source.

The simulator exists so the orchestrator can be exercised and re-run with
scripted faults without any external service.  It deliberately models the
distinction the whole orchestrator is built around:

* a command is *delivered and acked* (the queue step succeeds);
* the agent's config loader then either applies the value after a delay,
  rejects it, or never applies it.

Probes read the agent's *actual* loaded state, so a successful ACK can
never be mistaken for a successful rollout.  All timing is integer ticks on
a virtual clock; there is no wall-clock or randomness, hence identical
scenario specs produce identical traces.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .model import (
    Command,
    CommandKind,
    Event,
    Health,
    Instance,
    ProbeObservation,
    ConfigSpec,
)
from .sources import Inventory


@dataclass(frozen=True)
class BehaviorSpec:
    """Scripted behaviour of one instance's agent."""

    kind: str = "ok"
    """ok = apply after apply_delay; reject = refuse the load; stuck = never applies."""
    apply_delay: int = 1
    reject_delay: int = 1
    error: str = (
        "CONFIG_LOAD_REJECTED: schema validation failed for test-cfg-v2 "
        "(unknown key 'rollout.test_value' / validator version mismatch)"
    )
    health_until: int = -1
    """Global tick t with t < health_until the probe reports UNHEALTHY."""


class Agent:
    def __init__(self, inst: Instance, behavior: BehaviorSpec):
        self.inst = inst
        self.behavior = behavior
        self.inbox: list[Command] = []
        self.maintenance = False
        self.health = Health.HEALTHY
        self.loaded_version = inst.current_version
        self.loaded_value = inst.current_value
        self.load_state = "idle"  # idle | pending | applied | rejected
        self.last_error: str | None = None
        self._pending: dict | None = None


class AgentFleet:
    """Holds every simulated instance and its per-agent command queue."""

    def __init__(self, inventory: Inventory, behaviors: dict[str, BehaviorSpec]):
        self.inventory = inventory
        self.behaviors = behaviors
        self.agents: dict[str, Agent] = {
            inst.id: Agent(inst, behaviors.get(inst.id, BehaviorSpec()))
            for inst in inventory.instances
        }
        self.commands: list[Command] = []
        self._seq = 0

    def enqueue(
        self, instance_id: str, kind: CommandKind, payload: dict, tick: int
    ) -> Command:
        self._seq += 1
        cmd = Command(
            id=f"cmd-{self._seq:04d}",
            instance_id=instance_id,
            kind=kind,
            payload=dict(payload),
            seq=self._seq,
            queued_tick=tick,
        )
        self.commands.append(cmd)
        self.agents[instance_id].inbox.append(cmd)
        return cmd

    def queue_depth(self) -> int:
        return sum(len(a.inbox) for a in self.agents.values())

    def step(self, tick: int, events: list[Event]) -> None:
        """Advance every agent one virtual tick: drain queue, resolve effects."""
        for agent in self.agents.values():
            b = agent.behavior
            if b.health_until >= 0:
                agent.health = (
                    Health.UNHEALTHY if tick < b.health_until else Health.HEALTHY
                )

            # 1) Drain the per-agent command queue.  Ack here means "received",
            #    not "config loaded".
            while agent.inbox:
                cmd = agent.inbox.pop(0)
                cmd.status = "acked"
                cmd.acked_tick = tick
                events.append(
                    Event(
                        tick=tick,
                        kind="command_acked",
                        message=(
                            f"{agent.inst.id} acked {cmd.kind.value} {cmd.id} "
                            f"(command received; load effect unverified)"
                        ),
                        instance_id=agent.inst.id,
                        group=agent.inst.group,
                        fields={
                            "command_id": cmd.id,
                            "kind": cmd.kind.value,
                            "queued_tick": cmd.queued_tick,
                        },
                    )
                )

                if cmd.kind == CommandKind.MAINT_ON:
                    agent.maintenance = True
                elif cmd.kind == CommandKind.MAINT_OFF:
                    agent.maintenance = False
                elif cmd.kind == CommandKind.RESTORE:
                    # Restore is a direct local write of the known-good value.
                    agent.loaded_version = agent.inst.current_version
                    agent.loaded_value = agent.inst.current_value
                    agent.load_state = "applied"
                    agent.last_error = None
                    agent._pending = None
                    events.append(
                        Event(
                            tick=tick,
                            kind="agent_restore_applied",
                            message=(
                                f"{agent.inst.id} agent restored "
                                f"{agent.inst.current_version}"
                            ),
                            instance_id=agent.inst.id,
                            group=agent.inst.group,
                            fields={"version": agent.inst.current_version},
                        )
                    )
                elif cmd.kind == CommandKind.LOAD:
                    version = cmd.payload["version"]
                    value = cmd.payload["value"]
                    agent.load_state = "pending"
                    if b.kind == "reject":
                        agent._pending = {
                            "mode": "reject",
                            "due": tick + max(0, b.reject_delay),
                            "cmd_id": cmd.id,
                            "error": b.error,
                        }
                    elif b.kind == "stuck":
                        agent._pending = {
                            "mode": "stuck",
                            "due": 10**9,
                            "cmd_id": cmd.id,
                        }
                    else:
                        agent._pending = {
                            "mode": "apply",
                            "due": tick + max(0, b.apply_delay),
                            "cmd_id": cmd.id,
                            "version": version,
                            "value": value,
                        }

            # 2) Resolve scheduled load effects (actual config state changes).
            pending = agent._pending
            if pending is not None and tick >= pending["due"]:
                if pending["mode"] == "apply":
                    agent.loaded_version = pending["version"]
                    agent.loaded_value = pending["value"]
                    agent.load_state = "applied"
                    agent.last_error = None
                    events.append(
                        Event(
                            tick=tick,
                            kind="agent_config_applied",
                            message=(
                                f"{agent.inst.id} agent actually loaded "
                                f"{pending['version']}"
                            ),
                            instance_id=agent.inst.id,
                            group=agent.inst.group,
                            fields={
                                "version": pending["version"],
                                "value": pending["value"],
                                "command_id": pending["cmd_id"],
                            },
                        )
                    )
                    agent._pending = None
                elif pending["mode"] == "reject":
                    agent.load_state = "rejected"
                    agent.last_error = pending["error"]
                    events.append(
                        Event(
                            tick=tick,
                            kind="agent_load_rejected",
                            message=(
                                f"{agent.inst.id} loader rejected the new value: "
                                f"{pending['error']}"
                            ),
                            instance_id=agent.inst.id,
                            group=agent.inst.group,
                            fields={
                                "error": pending["error"],
                                "command_id": pending["cmd_id"],
                                "loaded_version": agent.loaded_version,
                            },
                        )
                    )
                    agent._pending = None
                # "stuck" never resolves; the engine's probe timeout owns it.

    def poll(self, tick: int) -> dict[str, ProbeObservation]:
        """Probe round: read the agents' actual reported state."""
        return {
            aid: ProbeObservation(
                instance_id=aid,
                tick=tick,
                health=agent.health,
                loaded_version=agent.loaded_version,
                loaded_value=agent.loaded_value,
                maintenance=agent.maintenance,
                load_state=agent.load_state,
                last_error=agent.last_error,
            )
            for aid, agent in self.agents.items()
        }
