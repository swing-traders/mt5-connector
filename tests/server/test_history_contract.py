"""History completion and generation metadata across the native and consumer wire."""

import calendar
import struct
from datetime import timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pytest
from mirror_samples import BROKER_EPOCH, CLOCK, UTC_EPOCH

from mt5connector.server.hub_history import Results
from mt5connector.server.repeated_hours import RepeatedHours
from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.broker_clock import BrokerClock
from mt5connector.server.wire.history_result import NativeHistoryRows
from mt5connector.wire import calls as client_calls

NS = 1_000_000_000


def native_ticks(stamps, through, generated=(), *, sampled_at=2_000_000_000):
    rows = np.zeros(len(stamps), dtype=np.dtype(list(mirror.TICKS.dtype)))
    rows["time"] = [stamp // 1000 for stamp in stamps]
    rows["time_msc"] = stamps
    rows["bid"] = 10.0
    rows["ask"] = 11.0
    body = struct.pack("<qqI", sampled_at, through, len(generated))
    body += b"".join(struct.pack("<q", minute) for minute in generated)
    return binary.Answer(1, 0, True, 0, len(rows), body + rows.tobytes())


@pytest.mark.parametrize("generated", [(), (60,), (60, 120)])
def test_native_history_decodes_real_generated_and_mixed_minutes(generated):
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    answer = native_ticks([60000, 120000], 180 * NS - 1, generated)

    result = calls.read_ea_result(row, answer)

    assert result.rows.size == 2
    assert result.served_through == 180 * NS - 1
    assert result.generated_minutes == generated


def test_generated_minutes_join_once_when_a_minute_crosses_parts():
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    first = calls.read_ea_result(row, native_ticks([60001, 60001], 180 * NS - 1, (60,)))
    second = calls.read_ea_result(row, native_ticks([60002, 120001], 180 * NS - 1, (60, 120)))

    joined = calls.joined(row, [first, second])
    count, body = calls.write_result(row, joined)
    decoded = client_calls.read_hub_result(
        client_calls.CALLS[client_calls.Call.COPY_TICKS_RANGE],
        binary.Answer(1, 0, True, 0, count, body),
    )

    assert decoded.rows["time_msc"].tolist() == [60001, 60001, 60002, 120001]
    assert decoded.generated_minutes == (60, 120)
    assert decoded.served_through == 180 * NS - 1


def test_history_parts_with_different_completion_boundaries_are_refused():
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    first = calls.read_ea_result(row, native_ticks([], 120 * NS - 1))
    second = calls.read_ea_result(row, native_ticks([], 180 * NS - 1))

    with pytest.raises(binary.CodecError, match="served boundary"):
        calls.joined(row, [first, second])


def test_clock_conversion_cuts_rows_and_flags_to_the_exact_window():
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    minute = BROKER_EPOCH - BROKER_EPOCH % 60
    utc_minute = UTC_EPOCH - UTC_EPOCH % 60
    answer = native_ticks(
        [minute * 1000 + 1, minute * 1000 + 15000, (minute + 120) * 1000],
        (minute + 120) * NS,
        (minute - 60, minute, minute + 60, minute + 120),
    )
    converter = Results(
        row,
        {"date_from": (utc_minute + 10) * NS, "date_to": (utc_minute + 70) * NS},
        CLOCK,
        RepeatedHours(),
    )

    result = converter.part(calls.read_ea_result(row, answer))

    assert result.rows["time_msc"].tolist() == [utc_minute * 1000 + 15000]
    assert result.generated_minutes == (utc_minute,)
    assert result.served_through == (utc_minute + 70) * NS


def test_empty_bar_history_retains_an_open_boundary_before_the_request_start():
    row = calls.CALLS[calls.Call.COPY_RATES_RANGE]
    native = binary.Answer(
        1, 0, True, 0, 0, struct.pack("<qqI", 2_000_000_000, (BROKER_EPOCH - 60) * NS, 0)
    )
    converter = Results(
        row,
        {
            "timeframe": mirror.TIMEFRAME_M1,
            "date_from": UTC_EPOCH * NS,
            "date_to": (UTC_EPOCH + 30) * NS,
        },
        CLOCK,
        RepeatedHours(),
    )

    result = converter.part(calls.read_ea_result(row, native))

    assert result.rows.size == 0
    assert result.served_through == (UTC_EPOCH - 60) * NS
    assert result.generated_minutes == ()


def test_a_skipped_hour_bar_cannot_close_after_the_terminal_sample_in_true_utc():
    day = calendar.timegm((2026, 3, 8, 0, 0, 0))
    rows = np.zeros(1, dtype=np.dtype(list(mirror.RATES.dtype)))
    rows["time"] = day + 9 * 3600
    sample = day + 10 * 3600 + 30 * 60
    body = struct.pack("<qqI", sample, (day + 10 * 3600) * NS, 0) + rows.tobytes()
    row = calls.CALLS[calls.Call.COPY_RATES_RANGE]
    converter = Results(
        row,
        {
            "timeframe": mirror.TIMEFRAME_H1,
            "date_from": (day + 7 * 3600) * NS + 1,
            "date_to": (day + 7 * 3600 + 30 * 60) * NS,
        },
        CLOCK,
        RepeatedHours(),
    )

    result = converter.part(calls.read_ea_result(row, binary.Answer(1, 0, True, 0, 1, body)))

    assert result.rows.size == 0
    assert result.served_through == (day + 7 * 3600) * NS


def test_skipped_hour_ticks_and_flags_stop_at_the_finished_true_utc_minute():
    day = calendar.timegm((2026, 3, 8, 0, 0, 0))
    earlier = day + 9 * 3600 - 60
    later = day + 10 * 3600 - 60
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    native = native_ticks(
        [earlier * 1000, later * 1000],
        (later + 60) * NS - 1,
        (earlier, later),
        sampled_at=day + 10 * 3600,
    )
    converter = Results(
        row,
        {"date_from": (day + 6 * 3600) * NS, "date_to": (day + 8 * 3600) * NS},
        CLOCK,
        RepeatedHours(),
    )

    result = converter.part(calls.read_ea_result(row, native))

    assert result.rows["time_msc"].tolist() == [(day + 7 * 3600 - 60) * 1000]
    assert result.generated_minutes == (day + 7 * 3600 - 60,)
    assert result.served_through == (day + 7 * 3600) * NS - 1


def test_utc_bar_cap_cuts_a_native_boundary_ahead_of_the_terminal_sample():
    day = calendar.timegm((2026, 10, 4, 0, 0, 0))
    first_open = calendar.timegm((2026, 10, 3, 15, 10, 0))
    closed = calendar.timegm((2026, 10, 3, 15, 30, 0))
    end = calendar.timegm((2026, 10, 3, 16, 0, 0))
    rows = np.zeros(2, dtype=np.dtype(list(mirror.RATES.dtype)))
    rows["time"] = [day + 100 * 60, day + 120 * 60]
    native = NativeHistoryRows(rows, (day + 140 * 60) * NS, sampled_at=day + 150 * 60)
    converter = Results(
        calls.CALLS[calls.Call.COPY_RATES_RANGE],
        {
            "timeframe": mirror.TIMEFRAME_M20,
            "date_from": first_open * NS,
            "date_to": end * NS,
        },
        BrokerClock(ZoneInfo("Australia/Lord_Howe"), timedelta()),
        RepeatedHours(),
    )

    result = converter.part(native)

    assert result.rows["time"].tolist() == [first_open]
    assert result.rows["time_close"].tolist() == [closed]
    assert result.served_through == closed * NS


def test_weekly_completion_uses_the_sunday_close_across_a_clock_change():
    first = calendar.timegm((2026, 10, 25, 0, 0, 0))
    second = calendar.timegm((2026, 11, 1, 0, 0, 0))
    boundary = calendar.timegm((2026, 11, 8, 0, 0, 0))
    first_close = calendar.timegm((2026, 10, 31, 21, 0, 0))
    last_close = calendar.timegm((2026, 11, 7, 22, 0, 0))
    rows = np.zeros(2, dtype=np.dtype(list(mirror.RATES.dtype)))
    rows["time"] = [first, second]
    converter = Results(
        calls.CALLS[calls.Call.COPY_RATES_RANGE],
        {
            "timeframe": mirror.TIMEFRAME_W1,
            "date_from": first_close * NS,
            "date_to": (boundary + 12 * 3600) * NS,
        },
        CLOCK,
        RepeatedHours(),
    )

    result = converter.part(NativeHistoryRows(rows, boundary * NS, sampled_at=boundary + 12 * 3600))

    assert result.rows["time_close"].tolist() == [first_close, last_close]
    assert result.served_through == last_close * NS
