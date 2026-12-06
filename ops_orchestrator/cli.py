"""Command line interface for the ops orchestrator.

Examples
--------
python -m ops_orchestrator collect
python -m ops_orchestrator run --scenario reject-load --strategy fixed
python -m ops_orchestrator run --scenario state-delay --strategy rolling --json
python -m ops_orchestrator compare
python -m ops_orchestrator rerun-check --scenario reject-load
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from . import __version__
from .comparison import compare, rerun_check
from .report import (
    format_collection,
    format_compare,
    format_rerun_check,
    format_run,
)
from .scenarios import SCENARIO_NAMES, run_named
from .sources import collect_instances


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ops_orchestrator",
        description="Inventory/probe-driven config rotation orchestrator with "
        "effect-verified queue, probe and rollback steps.",
    )
    parser.add_argument("--version", action="version", version=f"ops_orchestrator {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_collect = sub.add_parser("collect", help="collect and merge inventory + probe snapshots")
    p_collect.add_argument("--inventory", default=None, help="inventory JSON path")
    p_collect.add_argument("--probes", default=None, help="probe snapshot JSON path")
    p_collect.add_argument("--json", action="store_true", help="emit JSON")

    p_run = sub.add_parser("run", help="run one scenario with one strategy")
    p_run.add_argument(
        "--scenario", "-s", required=True, choices=SCENARIO_NAMES,
        help="scripted scenario to execute",
    )
    p_run.add_argument(
        "--strategy", "-S", default="rolling",
        choices=["fixed", "rolling"], help="scheduling strategy (default: rolling)",
    )
    p_run.add_argument("--batch-size", type=int, default=2, help="fixed batch size")
    p_run.add_argument("--min-available", type=int, default=1, help="healthy replicas kept per group")
    p_run.add_argument("--max-ticks", type=int, default=None, help="override virtual time budget")
    p_run.add_argument(
        "--events", choices=["key", "all", "none"], default="key",
        help="timeline verbosity (default: key)",
    )
    p_run.add_argument("--json", action="store_true", help="emit machine-readable JSON")

    p_cmp = sub.add_parser("compare", help="run all scenarios x strategies and compare")
    p_cmp.add_argument(
        "--scenarios", default=None,
        help="comma-separated subset, e.g. reject-load,state-delay",
    )
    p_cmp.add_argument(
        "--strategies", default="fixed,rolling",
        help="comma-separated strategies (default: fixed,rolling)",
    )
    p_cmp.add_argument("--batch-size", type=int, default=2)
    p_cmp.add_argument("--json", action="store_true")

    p_rerun = sub.add_parser("rerun-check", help="run a scenario twice and compare traces")
    p_rerun.add_argument("--scenario", "-s", default="reject-load", choices=SCENARIO_NAMES)
    p_rerun.add_argument("--strategy", "-S", default="rolling", choices=["fixed", "rolling"])
    p_rerun.add_argument("--batch-size", type=int, default=2)
    p_rerun.add_argument("--json", action="store_true")

    return parser


def _collect(args: argparse.Namespace) -> int:
    kwargs = {}
    if args.inventory:
        kwargs["inventory_path"] = args.inventory
    if args.probes:
        kwargs["probe_path"] = args.probes
    inv, report = collect_instances(**kwargs)
    if args.json:
        payload = {"inventory_scope": inv.scope, "inventory_config": inv.config,
                   "collection": report.to_dict()}
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(format_collection(inv, report))
    return 0


def _run(args: argparse.Namespace) -> int:
    overrides = {"max_ticks": args.max_ticks} if args.max_ticks else None
    result = run_named(
        args.scenario,
        args.strategy,
        batch_size=args.batch_size,
        min_available=args.min_available,
        config_overrides=overrides,
    )
    if args.json:
        print(json.dumps(result.to_dict(), ensure_ascii=False, indent=2))
    else:
        print(format_run(result, events_mode=args.events))
    # Expected blocked scenario is not a CLI failure; invariant violations are.
    if result.metrics["invariant_violations"]:
        return 2
    return 0


def _compare(args: argparse.Namespace) -> int:
    scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()] if args.scenarios else None
    strategies = [s.strip() for s in args.strategies.split(",") if s.strip()]
    rows = compare(scenarios=scenarios, strategies=strategies, batch_size=args.batch_size)
    if args.json:
        print(json.dumps([r.to_dict() for r in rows], ensure_ascii=False, indent=2))
    else:
        print(format_compare(rows))
    if any(r.invariant_violations for r in rows):
        return 2
    return 0


def _rerun_check(args: argparse.Namespace) -> int:
    info = rerun_check(args.scenario, args.strategy, batch_size=args.batch_size)
    if args.json:
        print(json.dumps(info, ensure_ascii=False, indent=2))
    else:
        print(format_rerun_check(info))
    return 0 if info["traces_identical"] else 1


def main(argv: Sequence[str] | None = None) -> int:
    # Keep Chinese report text readable regardless of the ambient locale.
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(encoding="utf-8")
            except Exception:
                pass
    parser = _build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "collect": _collect,
        "run": _run,
        "compare": _compare,
        "rerun-check": _rerun_check,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
