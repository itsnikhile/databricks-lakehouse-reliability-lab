"""Command line entry point for the local proof engine."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .engine import run_pipeline, write_results


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the local lakehouse proof engine.")
    parser.add_argument(
        "--results-dir",
        default="results",
        help="Directory for results.json and results.md. Default: results",
    )
    parser.add_argument(
        "--base-orders",
        type=int,
        default=12000,
        help="Number of clean base orders before defects are added.",
    )
    args = parser.parse_args()
    output = run_pipeline(base_orders=args.base_orders)
    payload = write_results(output, Path(args.results_dir))
    print(json.dumps(payload["metrics"], indent=2, sort_keys=True))
    failed = [name for name, ok in payload["metrics"]["checks"].items() if not ok]
    if failed:
        print("FAILED CHECKS: " + ", ".join(failed))
        return 1
    print("All local proof checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
