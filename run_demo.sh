#!/usr/bin/env bash
# End-to-end demo of the ops orchestrator.
# Usage: ./run_demo.sh
# Runs entirely offline with the Python standard library; every scenario is
# deterministic and can be re-run any number of times.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
export PYTHONPATH="$SCRIPT_DIR${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

hr() { printf '\n%s\n' "======================================================================"; }

hr
echo "STEP 1/5  collect service instances from inventory + probes"
hr
python3 -m ops_orchestrator collect

hr
echo "STEP 2/5  compare fixed-batch vs healthy-available rolling on all scenarios"
hr
python3 -m ops_orchestrator compare

hr
echo "STEP 3/5  reject-load scenario with FIXED batches (blocker pinpointed)"
hr
python3 -m ops_orchestrator run --scenario reject-load --strategy fixed --events key \
  | grep -vE '^\s+t=' || true
echo "---- full timeline available with: python3 -m ops_orchestrator run -s reject-load -S fixed"

hr
echo "STEP 4/5  state-delay scenario with HEALTHY-ROLLING (ACK vs actual load)"
hr
python3 -m ops_orchestrator run --scenario state-delay --strategy rolling --events key \
  | grep -E 'STATUS|totals|rg-|inst-api-02|rolling_skip|BLOCKER|verdict' || true

hr
echo "STEP 5/5  rerun determinism check (same scenario twice, compare trace hash)"
hr
python3 -m ops_orchestrator rerun-check --scenario reject-load --strategy rolling

hr
echo "DEMO COMPLETE. Run the test suite with:"
echo "  python3 -m unittest discover -s tests -v"
