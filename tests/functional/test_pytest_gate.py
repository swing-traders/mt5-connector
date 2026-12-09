import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from functional.pytest_gate import FLOOR_GAP_CASE, FLOOR_GAP_DISABLED, fail_skip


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
