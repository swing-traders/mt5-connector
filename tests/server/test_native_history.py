"""Closed native history windows and whole-minute admission against deterministic MT5 answers."""

import pytest
from native_history import NS, Outcome, bar, run_history, tick
from native_history import native_history as native_history

from mt5connector.wire import binary, calls, mirror
from tests.live import tickgen_oracle

FITTING = [tick(60001, 10), tick(90000, 12), tick(119999, 11)]


@pytest.mark.parametrize(
    "selection,expected",
    [
        (mirror.COPY_TICKS_ALL, FITTING),
        (mirror.COPY_TICKS_INFO, FITTING),
        (mirror.COPY_TICKS_TRADE, []),
        (3, FITTING),
    ],
)
def test_client_encoded_tick_selections_are_accepted_by_the_native_reader(
    native_history, selection, expected
):
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    count, body = calls.encode_arguments(
        row,
        {"symbol": "fixture", "date_from": 60 * NS, "date_to": 120 * NS - 1, "flags": selection},
    )
    decoded = calls.decode_arguments(row, binary.Request(1, row.call, count, body))
    result = run_history(
        native_history,
        {"bars": [bar()], "ticks": FITTING, "flags": decoded["flags"] & 0xFFFFFFFF},
    )

    assert result["state"] is Outcome.OK
    assert result["ticks"] == expected
    assert result["generated"] == []


@pytest.mark.parametrize("selection", [0, 4])
def test_an_unknown_tick_selection_fails_without_serving_the_window(native_history, selection):
    result = run_history(native_history, {"bars": [bar()], "ticks": FITTING, "flags": selection})

    assert result["state"] is Outcome.FAILED
    assert result["ticks"] == []
    assert result["generated"] == []
    assert result["boundary"] == 0


def test_a_forming_only_window_is_empty_with_a_boundary_before_its_start(native_history):
    result = run_history(
        native_history,
        {
            "start": 121 * NS,
            "end": 132 * NS,
            "present": 133,
            "bars": [bar(120)],
            "ticks": [tick(121001, 10)],
        },
    )

    assert result["state"] is Outcome.OK
    assert result["ticks"] == []
    assert result["boundary"] == 120 * NS - 1


def test_fitting_real_ticks_keep_ask_only_rows_duplicates_and_order(native_history):
    ticks = [FITTING[0], tick(60001, 10, flags=4), *FITTING[1:]]

    result = run_history(native_history, {"bars": [bar()], "ticks": ticks})

    assert result["ticks"] == ticks
    assert result["generated"] == []


@pytest.mark.parametrize(
    "ticks",
    [
        [tick(60001, 9), *FITTING[1:]],
        [*FITTING[:2], tick(119999, 10)],
        [FITTING[0], tick(90000, 13), FITTING[2]],
        [FITTING[0], tick(90000, 8), FITTING[2]],
        [FITTING[0], tick(90000, 12, flags=4), FITTING[2]],
        [FITTING[0], FITTING[2]],
        [],
    ],
)
def test_nonfitting_real_minutes_are_replaced_wholly(native_history, ticks):
    bids = tickgen_oracle.bids(1000, 1200, 900, 1100, 3, 1)
    expected = [
        tick(60000 + offset, price / 100)
        for price, offset in zip(bids, tickgen_oracle.offsets_ms(60, 3, len(bids)), strict=True)
    ]

    result = run_history(native_history, {"bars": [bar()], "ticks": ticks})

    assert result["state"] is Outcome.OK
    assert result["ticks"] == expected
    assert result["generated"] == [60]
    assert len(result["ticks"]) == 3


def test_barless_real_ticks_are_not_history(native_history):
    result = run_history(native_history, {"ticks": FITTING})

    assert result["state"] is Outcome.OK
    assert result["ticks"] == []
    assert result["generated"] == []


@pytest.mark.parametrize("selection,start,end", [(2, 60, 119), (1, 60, 60)])
def test_generated_flags_name_no_minute_without_returned_ticks(
    native_history, selection, start, end
):
    result = run_history(
        native_history,
        {
            "bars": [bar(volume=1)],
            "flags": selection,
            "start": start * NS,
            "end": end * NS,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["ticks"] == []
    assert result["generated"] == []
    assert result["boundary"] == end * NS


@pytest.mark.parametrize("volume", [0, 1, 2, 3, 4, 40])
def test_generation_preserves_the_oracles_price_path_and_timestamp_schedule(native_history, volume):
    bids = tickgen_oracle.bids(1000, 1200, 900, 1100, volume, 1)
    expected = [
        tick(60000 + offset, price / 100)
        for price, offset in zip(
            bids, tickgen_oracle.offsets_ms(60, volume, len(bids)), strict=True
        )
    ]

    result = run_history(native_history, {"bars": [bar(volume=volume)]})

    assert result["ticks"] == expected
    assert result["generated"] == ([60] if volume else [])


def test_a_doji_uses_the_last_moving_bar_before_the_callers_window(native_history):
    doji = (120, 10, 12, 9, 10, 8, 2, 0)
    bids = tickgen_oracle.bids(1000, 1200, 900, 1000, 8, -1)

    result = run_history(
        native_history,
        {
            "bars": [bar(), doji],
            "start": 120 * NS,
            "end": 179 * NS,
            "present": 180,
        },
    )

    assert [row[1] for row in result["ticks"]] == [price / 100 for price in bids]
    assert result["generated"] == [120]


@pytest.mark.parametrize("error, state", [(4403, Outcome.SYNCING), (4003, Outcome.FAILED)])
@pytest.mark.parametrize("ticks", [[], FITTING])
def test_failed_tick_reads_never_license_generation(native_history, error, state, ticks):
    result = run_history(native_history, {"bars": [bar()], "ticks": ticks, "ticks_error": error})

    assert result["state"] == state
    assert result["ticks"] == []
    assert result["generated"] == []


def test_tick_admission_precedes_the_partial_caller_cut(native_history):
    result = run_history(
        native_history,
        {
            "bars": [bar(), bar(120)],
            "ticks": [*FITTING, tick(121000, 9)],
            "start": 90 * NS,
            "end": 135 * NS,
            "present": 135,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["ticks"] == FITTING[1:]
    assert result["generated"] == []
    assert result["boundary"] == 120 * NS - 1


def test_mixed_minutes_keep_real_rows_replace_bad_minutes_and_drop_barless_rows(native_history):
    result = run_history(
        native_history,
        {
            "bars": [bar(), bar(120)],
            "ticks": [*FITTING, tick(121001, 9), tick(181001, 10)],
            "end": 239 * NS,
            "present": 240,
        },
    )

    assert result["state"] is Outcome.OK
    assert result["ticks"][:3] == FITTING
    assert len(result["ticks"]) == 6
    assert all(120000 <= row[5] < 180000 for row in result["ticks"][3:])
    assert result["generated"] == [120]
    assert result["boundary"] == 239 * NS


@pytest.mark.parametrize(
    "bars,ticks",
    [
        ([bar(60), bar(121)], []),
        ([bar()], list(reversed(FITTING))),
    ],
)
def test_invalid_grid_or_tick_order_fails_explicitly(native_history, bars, ticks):
    result = run_history(
        native_history,
        {
            "bars": bars,
            "ticks": ticks,
            "end": 179 * NS,
            "present": 180,
        },
    )

    assert result["state"] is Outcome.FAILED
    assert result["ticks"] == []


def test_native_tick_bounds_keep_the_original_nanosecond_edges(native_history):
    ticks = [
        tick(60000, 10),
        tick(60001, 10),
        tick(60002, 12),
        tick(60003, 12),
        tick(119999, 11),
    ]

    result = run_history(
        native_history,
        {
            "bars": [bar(volume=5)],
            "ticks": ticks,
            "start": 60 * NS + 1,
            "end": 60 * NS + 2_999_999,
        },
    )

    assert result["ticks"] == ticks[1:3]
    assert result["generated"] == []
    assert result["boundary"] == 60 * NS + 2_999_999


def test_a_generated_tick_before_a_nanosecond_start_has_no_flag(native_history):
    result = run_history(
        native_history,
        {
            "bars": [bar(volume=1)],
            "start": 90 * NS + 1,
            "end": 91 * NS,
        },
    )

    assert result["ticks"] == []
    assert result["generated"] == []
