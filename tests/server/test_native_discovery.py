"""Discovery chooses a proven server head or the terminal's last permitted position."""

from datetime import UTC, datetime

import pytest
from native_history import Outcome, ReadKind, bar, run_history
from native_history import native_history as native_history

from mt5connector.wire import mirror


@pytest.mark.parametrize("maxbars", [14, 100_000_000])
def test_history_within_the_limit_keeps_the_server_head_without_a_position_read(
    native_history, maxbars
):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": maxbars,
            "present": 780,
            "bars": [bar(60), bar(720)],
            "rates_failures": 1,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 60), (0, 60)]
    assert result["position_reads"] == []
    assert result["range_reads"][:2] == [(60, min(720, 60 + (maxbars - 11) * 60 - 1))] * 2


def test_history_over_the_limit_uses_its_last_position_without_looping(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(minute) for minute in range(60, 1261, 60)],
            "capacity_first": 480,
            "local_first": 480,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 480), (0, 480)]
    assert result["range_reads"] == [(60, 239), (480, 539)]
    assert result["position_reads"] == [(13, 1)]
    assert result["position_busies"] == [180]


@pytest.mark.parametrize("position_error", [-1, 4401, 4403])
def test_both_discovery_reads_loading_defer_without_an_empty_success(
    native_history, position_error
):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(minute) for minute in range(60, 1261, 60)],
            "rates_error": 4401,
            "position_error": position_error,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert 1 <= len(result["position_reads"]) <= 10
    assert set(result["position_reads"]) == {(13, 1)}
    assert 1 <= len(result["range_reads"]) <= 10
    assert set(result["range_reads"]) == {(60, 239)}


def test_an_impossible_capacity_read_does_not_starve_the_server_head(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(60), bar(1200)],
            "rates_failures": 1,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 60), (0, 60)]
    assert result["range_reads"] == [(60, 239), (60, 239)]
    assert result["position_reads"] == [(13, 1)]


@pytest.mark.parametrize("maxbars,positions", [(14, True), (15, False)])
def test_weekly_capacity_counts_calendar_weeks_rounding_up_with_one_extra(
    native_history, maxbars, positions
):
    first = int(datetime(2024, 1, 6, 23, 59, 59, tzinfo=UTC).timestamp())
    present = int(datetime(2024, 3, 31, 0, 0, 1, tzinfo=UTC).timestamp())
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "timeframe": mirror.TIMEFRAME_W1,
            "history_start": first,
            "maxbars": maxbars,
            "present": present,
            "rates_error": 4401,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert bool(result["position_reads"]) is positions
    if positions:
        assert set(result["position_reads"]) == {(maxbars - 1, 1)}


def test_tick_discovery_resumes_after_a_zero_volume_capacity_bar(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [
                bar(minute, volume=0 if minute == 480 else 3) for minute in range(60, 1261, 60)
            ],
            "capacity_first": 480,
            "local_first": 480,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["floors"] == [(1, 480), (0, 540)]
    assert result["range_reads"] == [(60, 239), (480, 539), (540, 719)]
    assert result["position_reads"] == [(13, 1)]


def test_an_empty_successful_position_cannot_settle_a_loading_archive(native_history):
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(60), bar(1200)],
            "rates_error": 4401,
            "position_empty_success": True,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert 1 <= len(result["position_reads"]) <= 10
    assert set(result["position_reads"]) == {(13, 1)}
    assert 1 <= len(result["range_reads"]) <= 10
    assert set(result["range_reads"]) == {(60, 239)}
