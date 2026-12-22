"""Run the local proof engine from a fresh checkout without installation."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse_reliability_lab.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
