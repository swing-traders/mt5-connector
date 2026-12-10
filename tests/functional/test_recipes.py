"""Each category's recipe: its stages in order, the login flattened through its first terminal
before any case and again at its end, its containers removed whatever failed."""

import importlib.util
import os
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from functional import __main__ as functional
from functional.categories import Category
from functional.runtime import Runtime

MAIN_PORT = 9000
GAP_PORT = 9100
SHORTENED = "tests/live/test_tickgen_shortened_cache.py"
HISTORY = "tests/live/test_tickgen_history.py"


class Job:
    """Records the stages a recipe runs, failing the one named."""

    def __init__(self, failing=None):
        self.environment = {"MT5_FUNCTIONAL": "1"}
        self.failing = failing
        self.stages = []

    def record(self, *stage):
        self.stages.append(stage)
        if stage[0] == self.failing:
            raise RuntimeError(f"{stage[0]} failed")

    def main(self, category):
        self.record("main")
        return "main", MAIN_PORT

    def flatten(self, port):
        self.record("flatten", port)

    def permissions(self, name):
        self.record("permissions", name)

    def round_trip(self, port):
        self.record("round_trip", port)

    def prime(self, port):
        self.record("prime", port)

    def live_and_capped(self, category, seed, port, owned):
        self.record("live_and_capped", seed, port)
        owned.append("live")
        return {"MT5_LIVE_HUB_URL": f"ws://127.0.0.1:{port}"}

    def candidate(self, category, seed, owned, *, shortened):
        name = "shortened" if shortened else "history"
        self.record("candidate", name, seed)
        owned.append(name)
        return name, {"MT5_TICK_RAW_DIR": name}

    def release(self, name, owned):
        self.record("release", name)
        owned.remove(name)

    def gap(self, category, owned):
        self.record("gap")
        owned.append("gap")
        return GAP_PORT, {"MT5_GAP_PREPARED_DIR": "gap"}

    def pytest(self, category, stage, paths, environment):
        self.record("pytest", category, stage, paths, environment.get(functional.SPAWNER_TERMINAL))

    def cleanup(self, owned):
        self.record("cleanup", tuple(owned))


SPAWNER_TERMINAL_CATEGORIES = [
    Category.COLD_HISTORY,
    Category.PAUSED_HISTORY,
    Category.CHART_LIFECYCLE,
    Category.CHART_LOAD,
    Category.CHART_CAPACITY,
    Category.CHART_CEILING,
    Category.SCHEDULING,
    Category.EXECUTION,
    Category.TERMINAL_DISRUPTIONS,
]


@pytest.mark.parametrize(
    ("category", "stages"),
    [
        (
            Category.LOGIN,
            [
                ("main",),
                ("flatten", MAIN_PORT),
                ("permissions", "main"),
                ("round_trip", MAIN_PORT),
                (
                    "pytest",
                    Category.LOGIN,
                    "logging",
                    ("tests/functional/test_terminal_logging.py",),
                    None,
                ),
                ("flatten", MAIN_PORT),
                ("cleanup", ()),
            ],
        ),
        (
            Category.HUB_READS,
            [
                ("main",),
                ("flatten", MAIN_PORT),
                ("permissions", "main"),
                ("prime", MAIN_PORT),
                ("live_and_capped", "main", MAIN_PORT),
                ("pytest", Category.HUB_READS, "live", ("tests/live",), None),
                ("flatten", MAIN_PORT),
                ("cleanup", ("live",)),
            ],
        ),
        (
            Category.HISTORY_ACCEPTANCE,
            [
                ("main",),
                ("flatten", MAIN_PORT),
                ("permissions", "main"),
                ("prime", MAIN_PORT),
                ("candidate", "shortened", "main"),
                ("pytest", Category.HISTORY_ACCEPTANCE, "shortened", (SHORTENED,), None),
                ("release", "shortened"),
                ("candidate", "history", "main"),
                ("pytest", Category.HISTORY_ACCEPTANCE, "full", (HISTORY,), None),
                ("release", "history"),
                ("flatten", MAIN_PORT),
                ("cleanup", ()),
            ],
        ),
        (
            Category.HISTORY_GAP,
            [
                ("gap",),
                ("pytest", Category.HISTORY_GAP, "gap", (HISTORY,), None),
                ("flatten", GAP_PORT),
                ("cleanup", ("gap",)),
            ],
        ),
        *(
            (
                category,
                [
                    ("pytest", category, "live", ("tests/live",), "1"),
                    ("cleanup", ()),
                ],
            )
            for category in SPAWNER_TERMINAL_CATEGORIES
        ),
    ],
    ids=str,
)
def test_each_category_runs_its_stages_with_the_flatten_around_its_cases(category, stages):
    job = Job()
    functional.certify_category(job, category)
    assert job.stages == stages


def test_a_failing_case_still_flattens_the_login_and_removes_the_containers():
    job = Job(failing="round_trip")
    with pytest.raises(RuntimeError, match="round_trip failed"):
        functional.certify_category(job, Category.LOGIN)
    assert job.stages[-2:] == [("flatten", MAIN_PORT), ("cleanup", ())]


def test_a_gap_whose_preparation_failed_has_no_candidate_left_to_flatten_through():
    job = Job(failing="gap")
    with pytest.raises(RuntimeError, match="gap failed"):
        functional.certify_category(job, Category.HISTORY_GAP)
    assert job.stages == [("gap",), ("cleanup", ())]


def test_test_ids_narrow_only_the_stage_whose_files_hold_them(monkeypatch, tmp_path):
    streamed = []
    runtime = SimpleNamespace(stream=lambda arguments, env: streamed.append(arguments))
    monkeypatch.setattr(functional, "selects", lambda arguments, environment: True)
    job = functional.Job(
        values={},
        runtime=runtime,
        image="image",
        stem="stem",
        output=tmp_path,
        environment={},
        env_file=tmp_path / ".env",
        pytest_args=(f"{HISTORY}::test_a_doji", "-x"),
    )
    job.pytest(Category.HISTORY_ACCEPTANCE, "shortened", (SHORTENED,), {})
    assert not job.tested
    job.pytest(Category.HISTORY_ACCEPTANCE, "full", (HISTORY,), {})
    job.pytest(Category.HISTORY_ACCEPTANCE, "shortened", (SHORTENED,), {})
    assert job.tested
    assert len(streamed) == 1
    arguments = streamed[0]
    assert f"{HISTORY}::test_a_doji" in arguments
    assert SHORTENED not in arguments
    assert arguments[arguments.index("--category") + 1] == Category.HISTORY_ACCEPTANCE
    assert "-x" in arguments


def test_a_pytest_stage_provides_a_working_nested_basetemp(tmp_path):
    source = tmp_path / "test_nested.py"
    source.write_text(
        "import pytest\n"
        "from functional.categories import Category\n\n"
        "@pytest.mark.category(Category.CHART_LOAD)\n"
        "def test_temporary_directory(tmp_path_factory):\n"
        "    directory = tmp_path_factory.mktemp('nested')\n"
        "    (directory / 'proof.txt').write_text('fixture ran')\n"
    )
    environment = {
        **os.environ,
        "PYTHONPATH": str(functional.ROOT),
        "PYTEST_PLUGINS": "functional.pytest_gate",
    }
    output = tmp_path / "run"
    job = functional.Job(
        values={},
        runtime=Runtime(lambda text: text),
        image="unused",
        stem="unused",
        output=output,
        environment=environment,
        env_file=tmp_path / "unused",
        pytest_args=(),
    )

    job.pytest(Category.CHART_LOAD, "live", (str(source),), environment)

    assert job.tested
    assert (output / "chart-load/live/pytest/nested0/proof.txt").read_text() == "fixture ran"


@pytest.mark.parametrize(
    "narrowing",
    [
        ("-k", "no_such_case"),
        ("tests/live/test_hub_live.py::test_no_such_case",),
    ],
    ids=["expression", "another-category-id"],
)
@pytest.mark.parametrize("selection_error", [False, True], ids=["empty", "collection_error"])
def test_an_empty_spawner_category_still_boots_flattens_and_cleans(
    monkeypatch, tmp_path, narrowing, selection_error
):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / "tests/live"))
    module_spec = importlib.util.spec_from_file_location(
        "empty_category_live_fixtures", root / "tests/live/conftest.py"
    )
    live_fixtures = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(live_fixtures)
    monkeypatch.setitem(sys.modules, "conftest", live_fixtures)
    import test_certification_helpers

    monkeypatch.setattr(test_certification_helpers, "live_fixtures", live_fixtures)
    runtime, _factory = test_certification_helpers.owned_terminal.__wrapped__(monkeypatch, tmp_path)
    events = []
    runtime.authorized.side_effect = lambda *args: events.append("authorized")
    runtime.cleanup.side_effect = lambda: events.append("cleanup")
    monkeypatch.setattr(
        live_fixtures, "confirm_flat", AsyncMock(side_effect=lambda *args: events.append("flat"))
    )

    def save_logs(arguments, *, stdout, stderr, check):
        stdout.write("terminal log\n")

    monkeypatch.setattr(live_fixtures.subprocess, "run", save_logs)

    def stream(arguments, *, env):
        with monkeypatch.context() as patch:
            patch.setattr(sys, "argv", arguments[1:])
            runpy.run_path(root / arguments[1], run_name="__main__")

    def selects(arguments, environment):
        if selection_error:
            raise RuntimeError("narrowing collection failed")
        return False

    monkeypatch.setattr(functional, "selects", selects)
    job = functional.Job(
        values={},
        runtime=SimpleNamespace(stream=stream),
        image="image",
        stem="stem",
        output=tmp_path,
        environment={},
        env_file=tmp_path / ".env",
        pytest_args=narrowing,
    )
    if selection_error:
        with pytest.raises(RuntimeError, match="narrowing collection failed"):
            job.pytest(
                Category.EXECUTION, "live", ("tests/live",), {functional.SPAWNER_TERMINAL: "1"}
            )
    else:
        job.pytest(Category.EXECUTION, "live", ("tests/live",), {functional.SPAWNER_TERMINAL: "1"})
    assert events == ["authorized", "flat", "authorized", "flat", "cleanup"]
    assert any(call.args[:2] == ("podman", "run") for call in runtime.command.call_args_list)
    assert not job.tested


@pytest.mark.parametrize(
    "narrowing",
    [
        ("-k", "no_such_case"),
        ("tests/live/test_hub_live.py::test_no_such_case",),
    ],
    ids=["expression", "another-category-id"],
)
def test_a_run_with_no_selected_test_fails_naming_its_narrowing(
    monkeypatch, tmp_path, capsys, narrowing
):
    values = {
        "MT5_LOGIN": "1",
        "MT5_PASSWORD": "unused",
        "MT5_SERVER": "demo",
        "MT5_LIVE_HUB_SYMBOL": "BTCUSD.a",
    }
    runtime = MagicMock()
    runtime.redact.side_effect = lambda text: text
    monkeypatch.setattr(functional, "ROOT", tmp_path)
    monkeypatch.setattr(functional.Path, "home", lambda: tmp_path)
    monkeypatch.setattr(functional.shutil, "which", lambda name: name)
    monkeypatch.setattr(functional.history, "materialize", lambda path: {"symbol": "BTCUSD.a"})
    monkeypatch.setattr(functional, "load", lambda path: values)
    monkeypatch.setattr(functional, "Runtime", lambda redact: runtime)
    monkeypatch.setattr(functional, "selects", lambda arguments, environment: False)
    monkeypatch.setattr(sys, "argv", ["functional", "--category", "execution", "--", *narrowing])
    with pytest.raises(SystemExit) as refused:
        functional.main()
    assert refused.value.code != 0
    printed = capsys.readouterr().out
    assert "narrowing" in printed
    assert all(argument in printed for argument in narrowing)
    assert "Functional certification passed." not in printed


def test_a_cleanup_failure_is_reported_after_the_failure_it_followed(capsys):
    try:
        try:
            raise ValueError("the case failed")
        finally:
            raise RuntimeError("the cleanup failed")
    except RuntimeError as failure:
        functional.report_failure(failure, lambda text: text)
    printed = capsys.readouterr().out.splitlines()
    assert len(printed) == 2
    assert "the case failed" in printed[0]
    assert "the cleanup failed" in printed[1]
