"""Select declared certification categories and contain a lost terminal to its job."""

import json
from pathlib import Path

import pytest

from .categories import Category


class ChartServiceLost(AssertionError):
    """The scenario entry exhausted its chart-service recovery bound."""


def pytest_addoption(parser):
    parser.addoption("--category", choices=list(Category))
    parser.addoption("--category-output", type=Path)


def pytest_configure(config):
    config.addinivalue_line("markers", "category(name, order=0): functional job and run order")
    config.addinivalue_line("markers", "unit: terminal-free helper test")


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    selected = config.getoption("--category")
    output = config.getoption("--category-output")
    if selected is None and output is None:
        return
    declared = set()
    for item in items:
        marks = list(item.iter_markers("category"))
        unit = item.get_closest_marker("unit") is not None
        if len(marks) + unit != 1:
            raise pytest.UsageError(f"{item.nodeid}: declare exactly one category or unit")
        if marks:
            if len(marks[0].args) != 1 or marks[0].args[0] not in Category:
                raise pytest.UsageError(f"{item.nodeid}: unknown category")
            declared.add(Category(marks[0].args[0]))
    if output is not None:
        output.write_text(json.dumps([category for category in Category if category in declared]))
    if selected is not None:
        kept = []
        deselected = []
        for item in items:
            mark = item.get_closest_marker("category")
            if mark is not None and mark.args[0] == selected:
                kept.append(item)
            else:
                deselected.append(item)
        kept.sort(key=lambda item: item.get_closest_marker("category").kwargs.get("order", 0))
        items[:] = kept
        config.hook.pytest_deselected(items=deselected)


def fail_skip(report):
    if report.skipped:
        report.outcome = "failed"
        report.longrepr = f"Certification forbids a skip: {report.nodeid}\n{report.longrepr}"
        if hasattr(report, "wasxfail"):
            del report.wasxfail


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    result = yield
    fail_skip(result.get_result())
    if call.excinfo is not None and isinstance(call.excinfo.value, ChartServiceLost):
        item.session.chart_service_lost = str(call.excinfo.value)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item, nextitem):
    result = yield
    reason = getattr(item.session, "chart_service_lost", None)
    if reason is not None:
        reporter = item.config.pluginmanager.getplugin("terminalreporter")
        for remaining in item.session.items[item.session.items.index(item) :]:
            reporter.write_line(f"not run: {remaining.nodeid}")
        pytest.exit(reason, returncode=1)
    return result


@pytest.hookimpl(tryfirst=True)
def pytest_collectreport(report):
    fail_skip(report)
