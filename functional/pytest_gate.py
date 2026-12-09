"""Fail skipped certification cases except the explicitly disabled live acceptances."""

import pytest

FLOOR_GAP_DISABLED = "floor-gap preparation is disabled pending its re-enable"
FLOOR_GAP_CASE = (
    "tests/live/test_hub_live.py::"
    "test_a_day_of_ticks_between_the_capped_terminals_floors_holds_no_synthesised_minute"
)
FIVE_DAYS_DISABLED = "five-day tick comparison is disabled pending its re-enable in #47 / 0.30.0"
FIVE_DAYS_CASE = (
    "tests/live/test_hub_live.py::"
    "test_each_real_tick_minute_matches_the_independent_native_capture[five-days]"
)


def fail_skip(report):
    if report.skipped:
        reason = report.longrepr
        if isinstance(reason, tuple):
            reason = reason[2].removeprefix("Skipped: ")
        if (report.nodeid, reason) in (
            (FLOOR_GAP_CASE, FLOOR_GAP_DISABLED),
            (FIVE_DAYS_CASE, FIVE_DAYS_DISABLED),
        ):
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
