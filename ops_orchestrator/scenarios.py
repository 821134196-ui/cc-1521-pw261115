"""Rerunnable scripted scenarios.

Every scenario is a pure function of the shipped inventory plus an explicit
per-instance behaviour script and engine parameters.  There is no randomness
and no wall clock, so ``run_named`` twice yields byte-identical event traces
(see :func:`ops_orchestrator.comparison.rerun_check`).

Scenario catalogue
------------------
``baseline``
    All agents apply the test value after a short deterministic delay.
    Both strategies converge; sanity reference.

``reject-load``
    ``inst-pay-02`` (group ``rg-pay``) receives and acks every load command
    but its loader rejects ``test-cfg-v2``.  The engine retries, then performs
    a probe-verified rollback, names ``inst-pay-02`` as the blocker and marks
    the later group ``rg-worker`` blocked.

``state-delay``
    Every instance eventually loads the value, but with staggered propagation
    delays (the slowest ``inst-api-02`` takes 12 ticks).  ``inst-api-03``
    reports UNHEALTHY for the first 6 ticks so the health-derived rolling
    window shrinks.  This is the scenario that compares rigid fixed batches
    against continuous healthy-available rolling.
"""
from __future__ import annotations

from dataclasses import dataclass

from .engine import OrchestratorConfig
from .sim import BehaviorSpec
from .sources import InventorySource
from .strategy import Strategy, build_strategy
from .model import ConfigSpec


TARGET = ConfigSpec(
    name="test-rollout-config",
    target_version="test-cfg-v2",
    target_value="canary-7f3a",
    scope={"env": "test", "team": "platform"},
)

OLD_VERSION = "test-cfg-v1"
OLD_VALUE = "stable-1a2b"

REJECT_ERROR = (
    "CONFIG_LOAD_REJECTED: schema validation failed for test-cfg-v2 "
    "(validator expects key 'rollout.test_value' as integer; got string "
    "'canary-7f3a'; agent validator v3.1 stale)"
)


@dataclass
class ScenarioSpec:
    name: str
    description: str
    behaviors: dict[str, BehaviorSpec]
    config: OrchestratorConfig
    target: ConfigSpec = TARGET

    def inventory(self):
        return InventorySource().load()


def _all_ok(apply_delay: int = 1) -> dict[str, BehaviorSpec]:
    inv = InventorySource().load()
    return {inst.id: BehaviorSpec(kind="ok", apply_delay=apply_delay) for inst in inv.instances}


def baseline_scenario() -> ScenarioSpec:
    return ScenarioSpec(
        name="baseline",
        description="All instances load the test config after a short delay; no faults.",
        behaviors=_all_ok(apply_delay=1),
        config=OrchestratorConfig(max_ticks=120, effect_timeout=25),
    )


def reject_load_scenario() -> ScenarioSpec:
    behaviors = _all_ok(apply_delay=1)
    # The headline failure: command is received/acked, load is refused.
    behaviors["inst-pay-02"] = BehaviorSpec(
        kind="reject",
        reject_delay=1,
        error=REJECT_ERROR,
    )
    # A same-group peer is slower but healthy, to show same-group drain
    # continuing around the blocker under the rolling policy.
    behaviors["inst-pay-03"] = BehaviorSpec(kind="ok", apply_delay=3)
    return ScenarioSpec(
        name="reject-load",
        description=(
            "inst-pay-02 acks the load command but its loader rejects the new "
            "value; retries + probe-verified rollback; rg-worker is blocked."
        ),
        behaviors=behaviors,
        config=OrchestratorConfig(
            max_ticks=120, max_load_attempts=2, effect_timeout=25,
            min_available=1,
        ),
    )


def state_delay_scenario() -> ScenarioSpec:
    # Staggered propagation delays create fixed-batch straggler effects.
    delays = {
        "inst-api-01": 2,
        "inst-api-02": 12,   # slow state convergence (command acked long before effect)
        "inst-api-03": 3,    # also starts unhealthy for the first 6 ticks
        "inst-pay-01": 3,
        "inst-pay-02": 8,
        "inst-pay-03": 2,
        "inst-worker-01": 2,
        "inst-worker-02": 6,
        "inst-worker-03": 4,
    }
    behaviors: dict[str, BehaviorSpec] = {}
    for iid, delay in delays.items():
        behaviors[iid] = BehaviorSpec(kind="ok", apply_delay=delay)
    behaviors["inst-api-03"] = BehaviorSpec(
        kind="ok", apply_delay=3, health_until=6
    )
    return ScenarioSpec(
        name="state-delay",
        description=(
            "Every instance converges but state propagation is delayed with "
            "staggered ticks; one instance is briefly unhealthy. Compares "
            "barrier batches vs healthy-available rolling."
        ),
        behaviors=behaviors,
        config=OrchestratorConfig(max_ticks=160, effect_timeout=30, min_available=1),
    )


SCENARIO_BUILDERS = {
    "baseline": baseline_scenario,
    "reject-load": reject_load_scenario,
    "state-delay": state_delay_scenario,
}
SCENARIO_NAMES = list(SCENARIO_BUILDERS.keys())


def get_scenario(name: str) -> ScenarioSpec:
    key = name.lower()
    if key not in SCENARIO_BUILDERS:
        raise ValueError(
            f"unknown scenario {name!r}; available: {', '.join(SCENARIO_NAMES)}"
        )
    return SCENARIO_BUILDERS[key]()


def run_named(
    scenario_name: str,
    strategy_name: str = "rolling",
    batch_size: int = 2,
    min_available: int = 1,
    config_overrides: dict | None = None,
):
    """Build a fresh scenario + strategy and execute one deterministic run."""
    from .engine import Orchestrator

    spec = get_scenario(scenario_name)
    config = spec.config
    if min_available is not None:
        config.min_available = min_available
    if config_overrides:
        for key, value in config_overrides.items():
            setattr(config, key, value)
    strategy: Strategy = build_strategy(
        strategy_name, batch_size=batch_size, min_available=config.min_available
    )
    orchestrator = Orchestrator(
        inventory=spec.inventory(),
        target=spec.target,
        behaviors=spec.behaviors,
        strategy=strategy,
        config=config,
        scenario_name=spec.name,
    )
    return orchestrator.run()
