"""Native closed-bar completion and explicit available-floor discovery."""

import pytest
from native_history import NS, Outcome, ReadKind, bar, run_history, tick
from native_history import native_history as native_history

from mt5connector.server.wire.history_wire import BAR_PERIOD_S


@pytest.mark.parametrize("period", BAR_PERIOD_S.values())
def test_every_frame_stops_at_its_last_closed_open(native_history, period):
    origin = 3 * 86400 if period == 604800 else 0
    request = {
        "kind": ReadKind.BARS,
        "start": (origin + period) * NS,
        "end": (origin + 3 * period + 10) * NS,
        "present": origin + 3 * period + 12,
        "period": period,
        "bars": [bar(origin + i * period) for i in (1, 2, 3)],
    }

    result = run_history(native_history, request)

    assert result["state"] is Outcome.OK
    assert result["bars"] == [origin + period, origin + 2 * period]
    assert result["boundary"] == (origin + 3 * period) * NS


@pytest.mark.parametrize("period", BAR_PERIOD_S.values())
def test_every_frame_includes_the_bar_closing_at_the_terminal_sample(native_history, period):
    origin = 3 * 86400 if period == 604800 else 0
    sample = origin + 3 * period

    result = run_history(
        native_history,
        {
            "kind": ReadKind.BARS,
            "start": (origin + period) * NS,
            "end": (sample + 12) * NS,
            "present": sample,
            "period": period,
            "bars": [bar(origin + i * period) for i in (1, 2, 3)],
        },
    )

    assert result["state"] is Outcome.OK
    assert result["bars"] == [origin + period, origin + 2 * period]
    assert result["boundary"] == sample * NS


@pytest.mark.parametrize("rows", [[], [bar()]])
@pytest.mark.parametrize("error", [-1, 4401, 4403])
def test_loading_never_becomes_an_empty_or_partial_success(native_history, rows, error):
    result = run_history(
        native_history, {"kind": ReadKind.BARS, "bars": rows, "rates_error": error}
    )

    assert result["state"] is Outcome.SYNCING
    assert result["bars"] == []


def test_an_unloaded_older_chunk_cannot_publish_the_loaded_suffix(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.BARS,
            "start": 60 * NS,
            "end": 360 * NS,
            "present": 420,
            "maxbars": 14,
            "bars": [bar(240), bar(300), bar(360)],
            "rates_error": 4401,
            "error_through": 180,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["bars"] == []


def test_an_empty_closed_window_still_reports_its_caller_boundary(native_history):
    result = run_history(native_history, {"kind": ReadKind.BARS, "end": 100 * NS})

    assert result["state"] is Outcome.OK
    assert result["bars"] == []
    assert result["boundary"] == 100 * NS


def test_sparse_discovery_keeps_the_first_bar_without_a_period_pair(native_history):
    first = 9 * 3600 + 8 * 60
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "present": first + 120,
            "bars": [bar(first)],
            "ticks": [],
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, first), (0, first)]


def test_discovery_defers_when_a_frame_has_no_first_date_after_its_build(native_history):
    result = run_history(native_history, {"kind": ReadKind.RANGES, "bars": []})

    assert result["state"] is Outcome.SYNCING
    assert result["error"] == 0
    assert result["floors"] == []


def test_discovery_covers_an_admitted_ask_only_zero_volume_minute(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "bars": [(60, 10, 10, 10, 10, 0, 2, 0)],
            "ticks": [tick(90000, 10, flags=4)],
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 60), (0, 60)]


def test_discovery_uses_the_same_capped_window_reads_that_serve_history(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(minute) for minute in range(60, 1201, 60)],
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 60), (0, 60)]


@pytest.mark.parametrize("local_first", [1020, 960])
def test_discovery_starts_at_the_available_frame_when_the_server_head_is_inaccessible(
    native_history, local_first
):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1860,
            "bars": [bar(minute) for minute in range(60, 1801, 60)],
            "local_first": local_first,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, local_first), (0, local_first)]
    assert result["range_reads"] == [(local_first, local_first + 179)]


def test_discovery_loads_the_server_head_before_reporting_an_uncapped_floor(native_history):
    request = {
        "kind": ReadKind.RANGES,
        "present": 1860,
        "bars": [bar(60), *[bar(minute) for minute in range(1020, 1801, 60)]],
        "local_first": 1020,
    }

    result = run_history(native_history, request)
    earlier = run_history(
        native_history, {**request, "kind": ReadKind.BARS, "start": 120 * NS, "end": 120 * NS}
    )

    assert earlier["bars"] == [60]
    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 60), (0, 60)]
    assert result["range_reads"] == [(60, 1800)]


def test_discovery_defers_while_the_uncapped_server_head_downloads(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "present": 1860,
            "bars": [bar(60), *[bar(minute) for minute in range(1020, 1801, 60)]],
            "local_first": 1020,
            "rates_error": 4401,
            "error_through": 960,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert 1 < len(result["range_reads"]) <= 10
    assert set(result["range_reads"]) == {(60, 1800)}


def test_bar_closes_select_the_exact_nanosecond_window(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.BARS,
            "present": 300,
            "start": 120 * NS + 1,
            "end": 180 * NS + 1,
            "bars": [bar(60), bar(120), bar(180)],
        },
    )

    assert result["state"] is Outcome.OK
    assert result["bars"] == [120]
    assert result["boundary"] == 180 * NS + 1
