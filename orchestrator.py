#!/usr/bin/env python3
"""Convenience entry point for the ops orchestrator.

Usage:
    python3 orchestrator.py collect
    python3 orchestrator.py compare
    python3 orchestrator.py run -s reject-load -S fixed
    python3 orchestrator.py rerun-check
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ops_orchestrator.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
