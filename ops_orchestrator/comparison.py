"""Cross-strategy comparison and rerunnability checks."""
from __future__ import annotations

from dataclasses import dataclass

from .engine import RunResult
from .scenarios import SCENARIO_NAMES, run_named


COMPARE_SCENARIOS = ["reject-load", "state-delay", "baseline"]
STRATEGIES = ["fixed", "rolling"]


@dataclass
class CompareRow:
    scenario: str
    strategy: str
    status: str
    ticks: int
    effective: int
    rolled_back: int
    blocked: int
    retries: int
    max_maint: int
    min_healthy_serving: int
    capacity_risk_ticks: int
    invariant_violations: int
    blocker: str | None
    trace_hash: str

    @classmethod
    def from_result(cls, r: RunResult) -> "CompareRow":
        blocker = None
        if r.blockers:
            b = r.blockers[0]
            blocker = f"{b['instance_id']}@{b['group']}({b['reason']})"
        strategy_key = {
            "fixed-batch": "fixed",
            "healthy-rolling": "rolling",
        }.get(r.strategy, r.strategy)
        return cls(
            scenario=r.scenario,
            strategy=strategy_key,
            status=r.status,
            ticks=r.ticks_elapsed,
            effective=r.totals.get("done", 0),
            rolled_back=r.totals.get("rolled_back", 0),
            blocked=r.totals.get("blocked", 0),
            retries=r.metrics["load_retries"],
            max_maint=r.metrics["max_concurrent_maintenance_global"],
            min_healthy_serving=r.metrics["min_healthy_serving_global"],
            capacity_risk_ticks=r.metrics["capacity_risk_ticks"],
            invariant_violations=len(r.metrics["invariant_violations"]),
            blocker=blocker,
            trace_hash=r.trace_hash,
        )

    def to_dict(self) -> dict:
        return self.__dict__


def compare(
    scenarios: list[str] | None = None,
    strategies: list[str] | None = None,
    batch_size: int = 2,
) -> list[CompareRow]:
    scenarios = scenarios or COMPARE_SCENARIOS
    strategies = strategies or STRATEGIES
    rows: list[CompareRow] = []
    for scenario in scenarios:
        for strategy in strategies:
            result = run_named(scenario, strategy, batch_size=batch_size)
            rows.append(CompareRow.from_result(result))
    return rows


def run_pair(
    scenario: str, strategy: str = "rolling", batch_size: int = 2
) -> tuple[RunResult, RunResult]:
    """Run the same scenario/strategy twice from fresh state."""
    first = run_named(scenario, strategy, batch_size=batch_size)
    second = run_named(scenario, strategy, batch_size=batch_size)
    return first, second


def rerun_check(
    scenario: str = "reject-load", strategy: str = "rolling", batch_size: int = 2
) -> dict:
    """Verify deterministic reruns: identical event traces and hash."""
    first, second = run_pair(scenario, strategy, batch_size)
    traces_equal = first.events == second.events
    hash_equal = first.trace_hash == second.trace_hash
    return {
        "scenario": scenario,
        "strategy": strategy,
        "run1_hash": first.trace_hash,
        "run2_hash": second.trace_hash,
        "events": len(first.events),
        "traces_identical": traces_equal and hash_equal,
        "status": first.status,
        "ticks": first.ticks_elapsed,
        "blockers": [b["instance_id"] for b in first.blockers],
    }
