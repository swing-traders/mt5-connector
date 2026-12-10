import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def gated(directory, *arguments):
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "functional.pytest_gate", "-q", *arguments],
        cwd=directory,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join(
                (str(ROOT), str(ROOT / "tests/live"), str(ROOT / "packages/client"))
            ),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )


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


CATEGORIZED = """
import pytest

from functional.categories import Category


@pytest.mark.category(Category.COLD_HISTORY, order=3)
def test_pacing():
    pass


@pytest.mark.category(Category.COLD_HISTORY, order=4)
def test_restart():
    pass


@pytest.mark.category(Category.CHART_LOAD)
def test_loaded():
    pass


@pytest.mark.category(Category.COLD_HISTORY, order=1)
def test_first_tick():
    pass


@pytest.mark.unit
def test_offline():
    pass
"""


def test_a_category_selects_its_own_tests_in_their_declared_order(tmp_path):
    (tmp_path / "test_case.py").write_text(CATEGORIZED)
    done = gated(tmp_path, "--collect-only", "--category", "cold-history", "test_case.py")
    assert done.returncode == 0, done.stdout + done.stderr
    assert re.findall(r"^test_case\.py::(\w+)$", done.stdout, re.MULTILINE) == [
        "test_first_tick",
        "test_pacing",
        "test_restart",
    ]


@pytest.mark.parametrize(
    "declaration",
    [
        "",
        "@pytest.mark.category(Category.LOGIN)\n@pytest.mark.category(Category.EXECUTION)\n",
        "@pytest.mark.category(Category.LOGIN)\n@pytest.mark.unit\n",
        "@pytest.mark.category('no-such-category')\n",
    ],
    ids=["none", "two", "category-and-unit", "unknown"],
)
def test_a_category_run_refuses_an_item_without_exactly_one_known_category(tmp_path, declaration):
    (tmp_path / "test_case.py").write_text(
        "import pytest\n\nfrom functional.categories import Category\n\n\n"
        f"{declaration}def test_declared():\n    pass\n"
    )
    done = gated(tmp_path, "--category", "login", "test_case.py")
    assert done.returncode != 0
    assert "test_case.py::test_declared" in done.stdout + done.stderr
    assert " passed" not in done.stdout


LOST_TERMINAL = """
import asyncio
import pathlib
from http import HTTPStatus

import certification
import pytest

SPAWNER = {"connected": True}
certification.SAFETY_TIMEOUT_S = 1


def read_health(url):
    if SPAWNER["connected"]:
        return HTTPStatus.OK, {"result": {"spawner": True}}
    return HTTPStatus.SERVICE_UNAVAILABLE, {"error": "spawner lost", "result": {"spawner": False}}


certification.read_health = read_health


@pytest.fixture(scope="session")
def terminal():
    yield "ws://127.0.0.1:9"
    pathlib.Path("teardown.txt").write_text("flattened")


@pytest.fixture
async def scenario(terminal):
    await certification.wait_chart_service(terminal)
    yield terminal


async def test_first_loses_chart_service(scenario):
    SPAWNER["connected"] = False
    await certification.with_chart_service(scenario, asyncio.sleep(60))


async def test_second(scenario):
    pass


async def test_third(scenario):
    pass
"""


def test_a_terminal_lost_after_a_cases_entry_ends_the_session_naming_the_cases_not_run(tmp_path):
    (tmp_path / "test_case.py").write_text(LOST_TERMINAL)
    done = gated(tmp_path, "-o", "asyncio_mode=auto", "-vv", "test_case.py")
    assert done.returncode == 1, done.stdout + done.stderr
    assert "test_case.py::test_first_loses_chart_service FAILED" in done.stdout
    assert "spawner lost" in done.stdout
    assert re.findall(r"^not run: (\S+)$", done.stdout, re.MULTILINE) == [
        "test_case.py::test_second",
        "test_case.py::test_third",
    ]
    assert "PASSED" not in done.stdout
    assert (tmp_path / "teardown.txt").read_text() == "flattened"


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
