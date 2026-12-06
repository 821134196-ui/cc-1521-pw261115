"""Tests for the pointwise ops orchestrator.

Run from the repository root:
    python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import contextlib
import io
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ops_orchestrator.cli import main as cli_main
from ops_orchestrator.comparison import CompareRow, compare, rerun_check
from ops_orchestrator.engine import Orchestrator, OrchestratorConfig
from ops_orchestrator.report import format_run
from ops_orchestrator.scenarios import (
    TARGET,
    get_scenario,
    run_named,
)
from ops_orchestrator.sim import BehaviorSpec
from ops_orchestrator.sources import collect_instances
from ops_orchestrator.strategy import build_strategy


class TestCollection(unittest.TestCase):
    def test_inventory_and_probes_merge(self):
        inv, report = collect_instances()
        self.assertEqual(len(inv.instances), 9)
        self.assertEqual(inv.group_order, ["rg-api", "rg-pay", "rg-worker"])
        self.assertEqual(len(report.rows), 9)
        self.assertEqual(
            sorted(report.probe_missing), ["inst-api-03", "inst-worker-03"]
        )
        self.assertIn("inst-ghost-09", report.orphan_probes)
        pay02 = next(r for r in report.rows if r["instance_id"] == "inst-pay-02")
        self.assertEqual(pay02["probe_loaded_version"], "test-cfg-v1")
        self.assertEqual(pay02["source"], "inventory+probe")
        missing = next(r for r in report.rows if r["instance_id"] == "inst-api-03")
        self.assertEqual(missing["probe_health"], "unknown")

    def test_collect_json_cli(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["collect", "--json"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(len(payload["collection"]["rows"]), 9)


class TestSafetyInvariant(unittest.TestCase):
    def test_no_group_ever_enters_maintenance_as_a_whole(self):
        for scenario in ("baseline", "reject-load", "state-delay"):
            for strategy in ("fixed", "rolling"):
                with self.subTest(scenario=scenario, strategy=strategy):
                    r = run_named(scenario, strategy)
                    self.assertEqual(r.status != "timeout", True,
                                     f"{scenario}/{strategy} timed out")
                    self.assertEqual(r.metrics["invariant_violations"], [])
                    sizes = {g["group"]: g["size"] for g in r.groups}
                    for snap in r.metrics["snapshots"]:
                        self.assertLessEqual(
                            snap["observed_maintenance"],
                            sizes[snap["group"]] - 1,
                            msg=(
                                f"{scenario}/{strategy} t={snap['tick']} group "
                                f"{snap['group']} had all replicas in maintenance"
                            ),
                        )
                    for g in r.groups:
                        self.assertLessEqual(
                            g["max_maintenance_observed"], g["size"] - 1
                        )


class TestRejectLoadBlocking(unittest.TestCase):
    def _run_both(self):
        return {s: run_named("reject-load", s) for s in ("fixed", "rolling")}

    def test_blocker_is_exact_instance_and_later_groups(self):
        for strategy, r in self._run_both().items():
            with self.subTest(strategy=strategy):
                self.assertEqual(r.status, "blocked")
                self.assertEqual(len(r.blockers), 1)
                b = r.blockers[0]
                self.assertEqual(b["instance_id"], "inst-pay-02")
                self.assertEqual(b["group"], "rg-pay")
                self.assertEqual(b["reason"], "load_rejected")
                self.assertEqual(b["attempts"], 2)
                self.assertEqual(b["blocked_groups"], ["rg-worker"])
                self.assertEqual(
                    set(b["blocked_instances"]),
                    {"inst-worker-01", "inst-worker-02", "inst-worker-03"},
                )
                self.assertIn("CONFIG_LOAD_REJECTED", b["evidence"])

                by_id = {i["instance_id"]: i for i in r.instances}
                self.assertEqual(by_id["inst-pay-02"]["phase"], "rolled_back")
                self.assertEqual(
                    by_id["inst-pay-02"]["final_loaded_version"], "test-cfg-v1"
                )
                self.assertEqual(by_id["inst-pay-02"]["load_attempts"], 2)
                for wid in ("inst-worker-01", "inst-worker-02", "inst-worker-03"):
                    self.assertEqual(by_id[wid]["phase"], "blocked")
                    self.assertEqual(
                        by_id[wid]["final_loaded_version"], "test-cfg-v1"
                    )
                # Same-group healthy peers still complete.
                self.assertEqual(by_id["inst-pay-01"]["phase"], "done")
                self.assertEqual(by_id["inst-pay-03"]["phase"], "done")
                self.assertEqual(
                    by_id["inst-pay-03"]["final_loaded_version"], "test-cfg-v2"
                )

                report = format_run(r, events_mode="key")
                self.assertIn("inst-pay-02", report)
                self.assertIn("rg-pay", report)
                self.assertIn("rg-worker", report)
                self.assertIn("BLOCKER", report)
                self.assertIn("CONFIG_LOAD_REJECTED", report)

    def test_ack_precedes_rejection_and_rollback_is_probe_confirmed(self):
        r = run_named("reject-load", "rolling")
        pay02 = [e for e in r.events if e["instance_id"] == "inst-pay-02"]
        ack_load = [
            e for e in pay02
            if e["kind"] == "command_acked" and e["fields"]["kind"] == "load_config"
        ]
        rejected = [e for e in pay02 if e["kind"] == "agent_load_rejected"]
        rb_confirmed = [
            e for e in pay02 if e["kind"] == "rollback_effective_confirmed"
        ]
        self.assertTrue(ack_load and rejected and rb_confirmed)
        self.assertLess(ack_load[0]["tick"], rejected[0]["tick"])
        self.assertEqual(rb_confirmed[0]["fields"]["restored_version"], "test-cfg-v1")
        # The ACK event must explicitly say receipt is not effect.
        self.assertIn("load effect unverified", ack_load[0]["message"])

    def test_cli_run_exit_and_output(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main([
                "run", "-s", "reject-load", "-S", "fixed", "--events", "key"
            ])
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("BLOCKER inst-pay-02 [group=rg-pay]", out)
        self.assertIn("blocked subsequent groups: rg-worker", out)


class TestStateDelayComparison(unittest.TestCase):
    def test_all_converge_and_ack_effect_gap_is_visible(self):
        rolling = run_named("state-delay", "rolling")
        fixed = run_named("state-delay", "fixed")
        for r in (rolling, fixed):
            self.assertEqual(r.status, "effective")
            self.assertEqual(r.totals["done"], 9)
            self.assertEqual(r.totals["rolled_back"], 0)
            by_id = {i["instance_id"]: i for i in r.instances}
            self.assertEqual(by_id["inst-api-02"]["final_loaded_version"], "test-cfg-v2")

        r = rolling
        by_id = {i["instance_id"]: i for i in r.instances}
        # Slow instance: load acked at t=7, probe-confirmed at t=19.
        self.assertEqual(by_id["inst-api-02"]["effective_tick"], 19)
        ack = next(
            e for e in r.events
            if e["instance_id"] == "inst-api-02"
            and e["kind"] == "command_acked"
            and e["fields"]["kind"] == "load_config"
        )
        self.assertEqual(ack["tick"], 7)
        self.assertGreaterEqual(
            by_id["inst-api-02"]["effective_tick"] - ack["tick"], 10
        )

    def test_rolling_beats_fixed_and_keeps_health_reserve(self):
        rows = compare(scenarios=["state-delay"], strategies=["fixed", "rolling"])
        by_strategy = {r.strategy: r for r in rows}
        self.assertEqual(set(by_strategy), {"fixed", "rolling"})
        f, ro = by_strategy["fixed"], by_strategy["rolling"]
        self.assertEqual(f.ticks, 53)
        self.assertEqual(ro.ticks, 43)
        self.assertLess(ro.ticks, f.ticks)
        # Rigid batch drains two healthy while api-03 is unhealthy -> zero
        # healthy serving for 4 ticks; health-aware rolling never does.
        self.assertEqual(f.capacity_risk_ticks, 4)
        self.assertEqual(f.min_healthy_serving, 0)
        self.assertEqual(ro.capacity_risk_ticks, 0)
        self.assertEqual(ro.min_healthy_serving, 1)
        self.assertEqual(f.invariant_violations, 0)
        self.assertEqual(ro.invariant_violations, 0)

    def test_compare_cli_json(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["compare", "--scenarios", "state-delay", "--json"])
        self.assertEqual(rc, 0)
        rows = json.loads(buf.getvalue())
        self.assertEqual({r["strategy"] for r in rows}, {"fixed", "rolling"})
        self.assertTrue(all(r["invariant_violations"] == 0 for r in rows))


class TestRerunDeterminism(unittest.TestCase):
    def test_rerun_check_reject(self):
        info = rerun_check("reject-load", "rolling")
        self.assertTrue(info["traces_identical"], info)
        self.assertEqual(info["run1_hash"], info["run2_hash"])
        self.assertEqual(info["blockers"], ["inst-pay-02"])

    def test_two_full_runs_have_identical_events(self):
        for scenario in ("reject-load", "state-delay", "baseline"):
            a = run_named(scenario, "fixed")
            b = run_named(scenario, "fixed")
            self.assertEqual(a.events, b.events, scenario)
            self.assertEqual(a.trace_hash, b.trace_hash, scenario)

    def test_rerun_cli(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["rerun-check", "--scenario", "reject-load"])
        self.assertEqual(rc, 0)
        self.assertIn("RESULT: PASS", buf.getvalue())
        self.assertIn("inst-pay-02", buf.getvalue())


class TestTimeoutRollbackPath(unittest.TestCase):
    def test_stuck_loader_times_out_and_rolls_back(self):
        spec = get_scenario("baseline")
        behaviors = dict(spec.behaviors)
        behaviors["inst-api-01"] = BehaviorSpec(kind="stuck")
        config = OrchestratorConfig(
            max_ticks=80, max_load_attempts=1, effect_timeout=5
        )
        orch = Orchestrator(
            inventory=spec.inventory(),
            target=TARGET,
            behaviors=behaviors,
            strategy=build_strategy("rolling"),
            config=config,
            scenario_name="stuck-custom",
        )
        r = orch.run()
        self.assertEqual(r.status, "blocked")
        self.assertEqual(len(r.blockers), 1)
        b = r.blockers[0]
        self.assertEqual(b["instance_id"], "inst-api-01")
        self.assertEqual(b["reason"], "effect_timeout")
        self.assertIn("probe still reports", b["evidence"])
        self.assertEqual(b["blocked_groups"], ["rg-pay", "rg-worker"])
        by_id = {i["instance_id"]: i for i in r.instances}
        self.assertEqual(by_id["inst-api-01"]["phase"], "rolled_back")
        self.assertEqual(by_id["inst-api-01"]["final_loaded_version"], "test-cfg-v1")
        rb = [e for e in r.events if e["kind"] == "rollback_effective_confirmed"
              and e["instance_id"] == "inst-api-01"]
        self.assertTrue(rb)
        self.assertEqual(r.metrics["invariant_violations"], [])

    def test_result_is_json_serializable(self):
        r = run_named("reject-load", "rolling")
        payload = r.to_dict()
        text = json.dumps(payload, ensure_ascii=False)
        self.assertIn("inst-pay-02", text)
        reloaded = json.loads(text)
        self.assertEqual(reloaded["trace_hash"], r.trace_hash)


if __name__ == "__main__":
    unittest.main(verbosity=2)
