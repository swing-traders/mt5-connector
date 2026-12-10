"""The functional categories, each one GitHub job of the `functional` workflow, in run order."""

import json
import os
import subprocess
import sys
import tempfile
from enum import StrEnum
from pathlib import Path

from . import ROOT


class Category(StrEnum):
    LOGIN = "login"
    HUB_READS = "hub-reads"
    HISTORY_ACCEPTANCE = "history-acceptance"
    HISTORY_GAP = "history-gap"
    COLD_HISTORY = "cold-history"
    PAUSED_HISTORY = "paused-history"
    CHART_LIFECYCLE = "chart-lifecycle"
    CHART_LOAD = "chart-load"
    CHART_CAPACITY = "chart-capacity"
    CHART_CEILING = "chart-ceiling"
    SCHEDULING = "scheduling"
    EXECUTION = "execution"
    TERMINAL_DISRUPTIONS = "terminal-disruptions"


def declared_categories():
    """Collect declarations without starting a terminal or executing a test."""
    with tempfile.TemporaryDirectory(prefix="mt5-categories-") as directory:
        output = Path(directory) / "categories.json"
        collected = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-p",
                "functional.pytest_gate",
                "--collect-only",
                "--category-output",
                str(output),
                "tests/live",
                "tests/functional/test_terminal_logging.py",
            ],
            cwd=ROOT,
            env={**os.environ, "PYTEST_PLUGINS": ""},
            capture_output=True,
            text=True,
            timeout=300,
        )
        if collected.returncode:
            raise RuntimeError(collected.stdout + collected.stderr)
        declared = [Category(value) for value in json.loads(output.read_text())]
    if set(declared) != set(Category):
        raise ValueError("the test declarations differ from Category")
    return declared
