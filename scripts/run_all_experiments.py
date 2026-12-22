"""Source checkout entry point for the benchmark CLI."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lab.cli import main, run_lab, write_reports  # noqa: E402, F401

if __name__ == "__main__":
    main()
