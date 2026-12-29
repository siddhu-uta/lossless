"""Run the cheating audit and write audit/AUDIT.md and audit/audit.json.

Usage: .venv/bin/python scripts/audit.py [--seeds N] [--workers N]
Exit code 0 only if the release gate passes.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from lossless.audit.run import write  # noqa: E402

if __name__ == "__main__":  # worker processes re-import this file (spawn start method)
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=5)
    ap.add_argument("--workers", type=int, default=None)
    args = ap.parse_args()
    g = write(Path(__file__).resolve().parent.parent / "audit", range(args.seeds), args.workers)
    print({k: v for k, v in g.items() if k != "habits"})
    sys.exit(0 if g["release"] else 1)
