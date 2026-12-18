"""Capped discovery includes every bar its dated history reads can serve."""

from pathlib import Path

import pytest
from native_history import HistoryCase, Outcome, ReadKind, bar, run_history
from native_history import native_history as native_history


def test_capped_floor_includes_dated_readable_bars_beyond_the_position_limit(
    native_history: Path,
) -> None:
    case: HistoryCase = {
        "maxbars": 14,
        "present": 1260,
        "bars": [bar(minute) for minute in range(60, 1261, 60)],
        "capacity_first": 240,
        "local_first": 240,
    }

    ranges = run_history(native_history, {**case, "kind": ReadKind.RANGES})
    bars = run_history(
        native_history,
        {
            **case,
            "kind": ReadKind.BARS,
            "start": 300 * 1_000_000_000,
            "end": 780 * 1_000_000_000,
        },
    )

    assert ranges["state"] is Outcome.OK
    assert bars["state"] is Outcome.OK
    assert bars["bars"][0] == 240
    assert dict(ranges["floors"])[1] == bars["bars"][0]
    assert ranges["floors"] == [(1, 240), (0, 240)]


@pytest.mark.parametrize("local_first,first_date_available", [(1320, True), (240, False)])
def test_unavailable_built_first_date_defers_after_capacity_proof(
    native_history: Path, local_first: int, first_date_available: bool
) -> None:
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(minute) for minute in range(60, 1261, 60)],
            "capacity_first": 240,
            "local_first": local_first,
            "first_date_available": first_date_available,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert result["position_reads"] == [(13, 1)]


@pytest.mark.parametrize("rates_error", [-1, 4401, 4403])
def test_loading_dated_floor_defers_after_capacity_proof(
    native_history: Path, rates_error: int
) -> None:
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(minute) for minute in range(60, 1261, 60)],
            "capacity_first": 240,
            "local_first": 240,
            "rates_error": rates_error,
            "position_error": 0,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert result["position_reads"] == [(13, 1)]


def test_empty_dated_floor_defers_after_capacity_proof(native_history: Path) -> None:
    result = run_history(
        native_history,
        {
            "kind": ReadKind.RANGES,
            "maxbars": 14,
            "present": 1260,
            "bars": [bar(minute) for minute in range(60, 1261, 60)],
            "capacity_first": 240,
            "local_first": 240,
            "rates_empty_success": True,
        },
    )

    assert result["state"] is Outcome.SYNCING
    assert result["floors"] == []
    assert result["position_reads"] == [(13, 1)]
