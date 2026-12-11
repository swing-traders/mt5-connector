"""Category bounds follow the workflow and include time already spent in job setup."""

import math
from types import SimpleNamespace

import pytest

from functional import budget
from functional.certify import SETTLE_SECONDS


@pytest.mark.parametrize("minutes", [60, 90])
def test_work_bound_reserves_pytest_teardown_and_post_pytest_cleanup(
    monkeypatch, tmp_path, minutes
):
    workflow = tmp_path / ".github/workflows/functional.yml"
    workflow.parent.mkdir(parents=True)
    workflow.write_text(f"\n  certify:\n    timeout-minutes: {minutes}\n  result:\n")
    monkeypatch.setattr(budget, "ROOT", tmp_path)
    assert budget.TEARDOWN_RESERVE_S == SETTLE_SECONDS + budget.EA_BUSY_MARGIN_S
    assert budget.category_seconds() == minutes * 60 - (
        SETTLE_SECONDS
        + budget.EA_BUSY_MARGIN_S
        + math.ceil(budget.LONGEST_POST_PYTEST_S + budget.EA_BUSY_MARGIN_S)
    )


def test_job_setup_time_is_already_charged_to_the_work_deadline(monkeypatch):
    monkeypatch.setattr(budget, "time", SimpleNamespace(time=lambda: 130, monotonic=lambda: 10))
    monkeypatch.setattr(budget, "category_seconds", lambda: 100)
    assert budget.work_deadline("100") == 80
    assert budget.work_deadline() == 110
