"""Exact request instants survive broker-clock conversion and generated-minute attribution."""

import calendar
from datetime import timedelta
from zoneinfo import ZoneInfo

from mirror_samples import CLOCK
from test_history_contract import NS, native_ticks

from mt5connector.server.hub_history import Results
from mt5connector.server.hub_utc import broker_arguments
from mt5connector.server.repeated_hours import RepeatedHours
from mt5connector.server.wire import calls
from mt5connector.server.wire.broker_clock import BrokerClock


def test_nanosecond_edges_survive_widening_across_a_clock_change():
    day = calendar.timegm((2026, 3, 8, 0, 0, 0))
    start = (day + 7 * 3600) * NS + 1
    end = (day + 7 * 3600) * NS + 2_999_999
    arguments = {"symbol": "X", "date_from": start, "date_to": end, "flags": -1}
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    native = native_ticks(
        [(day + 9 * 3600) * 1000 + delta for delta in (1, 2, 3)] + [(day + 10 * 3600) * 1000],
        (day + 10 * 3600) * NS + 2_999_999,
        sampled_at=day + 12 * 3600,
    )

    forwarded = broker_arguments(row, arguments, CLOCK)
    result = Results(row, arguments, CLOCK, RepeatedHours()).part(calls.read_ea_result(row, native))

    assert forwarded["date_from"] == (day + 9 * 3600) * NS + 1
    assert forwarded["date_to"] == (day + 10 * 3600) * NS + 2_999_999
    assert result.rows["time_msc"].tolist() == [
        (day + 7 * 3600) * 1000 + 1,
        (day + 7 * 3600) * 1000 + 2,
    ]
    assert result.served_through == end


def test_broker_minute_flags_follow_returned_ticks_across_a_nonminute_offset():
    clock = BrokerClock(ZoneInfo("UTC"), timedelta(seconds=30))
    row = calls.CALLS[calls.Call.COPY_TICKS_RANGE]
    native = native_ticks([110000], 110 * NS, (60,), sampled_at=140)
    arguments = {"date_from": 80 * NS, "date_to": 80 * NS}

    result = Results(row, arguments, clock, RepeatedHours()).part(calls.read_ea_result(row, native))

    assert result.rows["time_msc"].tolist() == [80000]
    assert result.generated_minutes == (30,)
    assert result.served_through == 80 * NS
