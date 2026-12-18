"""NT request bounds remain exact through the history client's wire arguments."""

from datetime import UTC, datetime, timedelta

import pytest
from test_data import make_client, minute_bars_request, rate_rows, tick_rows, ticks_request

from mt5connector.client.hub import Answered
from mt5connector.wire import calls

SECOND = 1_752_570_000


@pytest.mark.parametrize("bounds", ["nanoseconds", "datetime", "fractional-millisecond"])
async def test_subsecond_tick_bounds_exclude_ticks_just_outside_either_edge(monkeypatch, bounds):
    client, connection, _provider, _loop = make_client()
    start = SECOND * 1000 + 123
    end = SECOND * 1000 + 789
    records = tick_rows(start - 1, start, start + 1, end - 1, end, end + 1)

    async def serve(call, **arguments):
        assert call is calls.Call.COPY_TICKS_RANGE
        selected = records[
            [
                arguments["date_from"] <= int(stamp) * 1_000_000 <= arguments["date_to"]
                for stamp in records["time_msc"]
            ]
        ]
        return Answered(selected, 0, arguments["date_to"])

    monkeypatch.setattr(connection.session, "deferring", serve, raising=False)
    request = ticks_request(SECOND, SECOND + 1)
    request.start = start * 1_000_000
    request.end = end * 1_000_000
    expected = [start, start + 1, end - 1, end]
    if bounds == "datetime":
        second = datetime(2025, 7, 15, 9, 0, tzinfo=UTC)
        request.start = second + timedelta(milliseconds=123)
        request.end = second + timedelta(milliseconds=789)
    elif bounds == "fractional-millisecond":
        request.start += 1
        request.end += 999_999
        expected = [start + 1, end - 1, end]

    await client._request_quote_ticks(request)

    delivered = client._handle_quote_ticks.call_args.args[1]
    assert [tick.ts_event for tick in delivered] == [stamp * 1_000_000 for stamp in expected]


async def test_a_tick_at_one_millisecond_after_an_exact_second_end_is_excluded(monkeypatch):
    client, connection, _provider, _loop = make_client()
    end = SECOND * 1000 + 10_000
    records = tick_rows(end - 1, end, end + 1)

    async def serve(call, **arguments):
        selected = records[
            [
                arguments["date_from"] <= int(stamp) * 1_000_000 <= arguments["date_to"]
                for stamp in records["time_msc"]
            ]
        ]
        return Answered(selected, 0, arguments["date_to"])

    monkeypatch.setattr(connection.session, "deferring", serve, raising=False)

    await client._request_quote_ticks(ticks_request(SECOND + 9, SECOND + 10))

    delivered = client._handle_quote_ticks.call_args.args[1]
    assert [tick.ts_event for tick in delivered] == [(end - 1) * 1_000_000, end * 1_000_000]


async def test_bar_selection_uses_exact_close_bounds_instead_of_open_bounds(monkeypatch):
    client, connection, _provider, _loop = make_client()
    records = rate_rows(SECOND, SECOND + 60, SECOND + 120)

    async def serve(call, **arguments):
        assert call is calls.Call.COPY_RATES_RANGE
        selected = records[
            [
                arguments["date_from"] <= int(stamp) * 1_000_000_000 <= arguments["date_to"]
                for stamp in records["time_close"]
            ]
        ]
        return Answered(selected, 0, arguments["date_to"])

    monkeypatch.setattr(connection.session, "deferring", serve, raising=False)
    request = minute_bars_request(SECOND + 60, SECOND + 120)
    request.start += 1

    await client._request_bars(request)

    delivered = client._handle_bars.call_args.args[1]
    assert [bar.ts_event for bar in delivered] == [(SECOND + 120) * 1_000_000_000]
