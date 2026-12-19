"""The functional categories are the ones the tests declare, one per live test."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from functional.categories import Category

ROOT = Path(__file__).resolve().parents[2]

DECLARATIONS = """
import json
import os


def pytest_collection_finish(session):
    rows = [
        {
            "nodeid": item.nodeid,
            "categories": [mark.args[0] for mark in item.iter_markers("category")],
            "unit": item.get_closest_marker("unit") is not None,
        }
        for item in session.items
    ]
    with open(os.environ["DECLARATIONS_OUTPUT"], "w") as output:
        json.dump(rows, output)
"""


@pytest.fixture(scope="module")
def declarations(tmp_path_factory):
    directory = tmp_path_factory.mktemp("declarations")
    (directory / "declarations.py").write_text(DECLARATIONS)
    output = directory / "declared.json"
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-p",
            "declarations",
            "tests/live",
            "tests/functional",
        ],
        cwd=ROOT,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join((str(directory), str(ROOT))),
            "DECLARATIONS_OUTPUT": str(output),
        },
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return json.loads(output.read_text())


def test_every_live_test_declares_one_category_or_is_an_offline_unit(declarations):
    live = [row for row in declarations if row["nodeid"].startswith("tests/live/")]
    assert live
    assert [row for row in live if len(row["categories"]) + row["unit"] != 1] == []


def test_the_categories_the_tests_declare_are_the_category_enum(declarations):
    declared = {category for row in declarations for category in row["categories"]}
    assert declared == set(Category)


def categories(*arguments):
    return subprocess.run(
        [sys.executable, "-m", "functional", "categories", *arguments],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_the_job_list_is_the_category_enum_in_run_order():
    listed = categories()
    assert listed.returncode == 0, listed.stdout + listed.stderr
    assert listed.stdout.splitlines() == list(Category)
    matrix = categories("--json")
    assert matrix.returncode == 0, matrix.stdout + matrix.stderr
    assert json.loads(matrix.stdout) == list(Category)


def test_a_selection_keeps_run_order_and_an_empty_one_selects_every_category():
    selected = categories("--json", "--select", "execution, login")
    assert selected.returncode == 0, selected.stdout + selected.stderr
    assert json.loads(selected.stdout) == [Category.LOGIN, Category.EXECUTION]
    every = categories("--json", "--select", "")
    assert json.loads(every.stdout) == list(Category)


def test_a_selection_naming_no_category_is_refused():
    refused = categories("--json", "--select", "login,no-such-category")
    assert refused.returncode != 0
    assert "no-such-category" in refused.stdout + refused.stderr
