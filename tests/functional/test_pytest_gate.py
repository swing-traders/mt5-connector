import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from functional.pytest_gate import (
    FIVE_DAYS_CASE,
    FIVE_DAYS_DISABLED,
    FLOOR_GAP_CASE,
    FLOOR_GAP_DISABLED,
    fail_skip,
)


@pytest.mark.parametrize(
    ("nodeid", "reason", "outcome"),
    [
        (FIVE_DAYS_CASE, FIVE_DAYS_DISABLED, "skipped"),
        (FIVE_DAYS_CASE, "missing native history", "failed"),
        (FIVE_DAYS_CASE, f"{FIVE_DAYS_DISABLED}: another reason", "failed"),
        (FIVE_DAYS_CASE.replace("[five-days]", "[minute-1424]"), FIVE_DAYS_DISABLED, "failed"),
    ],
    ids=["allowed", "wrong-reason", "extended-reason", "minute-1424"],
)
def test_only_the_disabled_five_day_case_may_skip(nodeid, reason, outcome):
    report = SimpleNamespace(
        skipped=True,
        nodeid=nodeid,
        longrepr=("tests/live/test_hub_live.py", 1, f"Skipped: {reason}"),
        outcome="skipped",
    )
    fail_skip(report)
    assert report.outcome == outcome


@pytest.mark.parametrize(
    ("certification", "window", "summary"),
    [
        ("1", "five-days", "1 skipped"),
        ("1", "minute-1424", "1 failed"),
        ("0", "five-days", "1 failed"),
    ],
    ids=["certification-five-days", "certification-minute-1424", "manual-five-days"],
)
def test_the_five_day_skip_applies_only_to_certification(certification, window, summary):
    root = Path(__file__).resolve().parents[2]
    source = """
import sys
import pytest
import test_hub_live as live

live.session = pytest.fixture(lambda: None)
live.native_windows = pytest.fixture(lambda: (None, {
    "windows": {sys.argv[1]: {"start_utc": 0, "end_utc_exclusive": 60, "ticks": 0}},
    "clock": {"timezone": "America/New_York", "offset_hours": 7},
}))
live.native_tick_minutes = lambda *args: {}
raise SystemExit(pytest.main([
    "-p", "functional.pytest_gate", "-o", "addopts=-ra", "-q",
    "tests/live/test_hub_live.py::"
    f"test_each_real_tick_minute_matches_the_independent_native_capture[{sys.argv[1]}]",
]))
"""
    done = subprocess.run(
        [sys.executable, "-c", source, window],
        cwd=root,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join(
                (
                    str(root),
                    str(root / "tests/live"),
                    str(root / "packages/client"),
                    str(root / "packages/server"),
                )
            ),
            "MT5_FUNCTIONAL": certification,
            "MT5_LIVE_HUB_SYMBOL": "TEST",
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert summary in done.stdout, done.stdout + done.stderr
    if summary == "1 skipped":
        assert done.returncode == 0, done.stdout + done.stderr
        assert FIVE_DAYS_DISABLED in done.stdout
    else:
        assert done.returncode == 1, done.stdout + done.stderr
        assert f"{window}: no native ticks" in done.stdout


@pytest.mark.parametrize(
    ("nodeid", "reason", "outcome"),
    [
        (FLOOR_GAP_CASE, FLOOR_GAP_DISABLED, "skipped"),
        (FLOOR_GAP_CASE, "missing native history", "failed"),
        ("tests/live/test_hub_live.py::test_other", FLOOR_GAP_DISABLED, "failed"),
    ],
)
def test_only_the_disabled_floor_gap_case_may_skip(nodeid, reason, outcome):
    report = SimpleNamespace(skipped=True, nodeid=nodeid, longrepr=reason, outcome="skipped")
    fail_skip(report)
    assert report.outcome == outcome


@pytest.mark.parametrize(
    "source",
    [
        "import pytest\ndef test_blocked(): pytest.skip('missing native history')",
        "import pytest\n@pytest.mark.skip(reason='missing native history')\n"
        "def test_blocked(): pass",
        "import pytest\npytest.skip('missing native history', allow_module_level=True)",
        "import pytest\n@pytest.mark.xfail(reason='missing native history')\n"
        "def test_blocked(): assert False",
    ],
    ids=["call", "setup", "collection", "xfail"],
)
def test_a_skipped_certification_case_fails_with_its_name_and_reason(tmp_path, source):
    (tmp_path / "test_case.py").write_text(source)
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "functional.pytest_gate", "-q", "test_case.py"],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode != 0
    assert "Certification forbids a skip: test_case.py" in done.stdout
    assert "missing native history" in done.stdout


def test_a_complete_certification_case_passes(tmp_path):
    (tmp_path / "test_case.py").write_text("def test_complete(): assert True")
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "functional.pytest_gate", "-q", "test_case.py"],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stdout + done.stderr
