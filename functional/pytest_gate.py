"""Fail skipped certification cases except the disabled floor-gap acceptance."""

import pytest

FLOOR_GAP_DISABLED = "floor-gap preparation is disabled pending its re-enable"
FLOOR_GAP_CASE = (
    "tests/live/test_hub_live.py::"
    "test_a_day_of_ticks_between_the_capped_terminals_floors_holds_no_synthesised_minute"
)


def fail_skip(report):
    if report.skipped:
        if report.nodeid == FLOOR_GAP_CASE and FLOOR_GAP_DISABLED in str(report.longrepr):
            return
        report.outcome = "failed"
        report.longrepr = f"Certification forbids a skip: {report.nodeid}\n{report.longrepr}"
        if hasattr(report, "wasxfail"):
            del report.wasxfail


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    result = yield
    fail_skip(result.get_result())


@pytest.hookimpl(tryfirst=True)
def pytest_collectreport(report):
    fail_skip(report)
