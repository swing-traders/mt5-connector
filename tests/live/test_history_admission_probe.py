"""The live history probes preserve complete minutes and identify generated candidates."""

from types import SimpleNamespace

import numpy as np
import pytest
import test_hub_live as live

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("offset", [0, 1, 54])
async def test_admission_probe_reads_the_whole_minutes_containing_its_window(monkeypatch, offset):
    opened = 60_000
    bars = np.array(
        [(opened, 1.0, 2.0, 1.0, 2.0, 2), (opened + 60, 1.0, 2.0, 1.0, 2.0, 2)],
        dtype=[
            ("time", "i8"),
            ("open", "f8"),
            ("high", "f8"),
            ("low", "f8"),
            ("close", "f8"),
            ("tick_volume", "i8"),
        ],
    )
    ticks = np.array(
        [
            (opened * 1000, 1.0, live.mirror.TICK_FLAG_BID),
            ((opened + 59) * 1000, 2.0, live.mirror.TICK_FLAG_BID),
            ((opened + 60) * 1000, 1.0, live.mirror.TICK_FLAG_BID),
            ((opened + 119) * 1000, 2.0, live.mirror.TICK_FLAG_BID),
        ],
        dtype=[("time_msc", "i8"), ("bid", "f8"), ("flags", "u4")],
    )
    reads = {}

    async def ask(_session, _call, **_arguments):
        return SimpleNamespace(result=SimpleNamespace(digits=5))

    async def synced(_session, call, **arguments):
        start = arguments["date_from"]
        end = arguments["date_to"]
        reads[call] = (start, end)
        if call is live.Call.COPY_RATES_RANGE:
            stamps = (bars["time"] + 60) * live.NS
            rows = bars[(stamps >= start) & (stamps <= end)]
        else:
            stamps = ticks["time_msc"] * 1_000_000
            rows = ticks[(stamps >= start) & (stamps <= end)]
        return SimpleNamespace(result=rows, served_through=end, generated_minutes=())

    monkeypatch.setattr(live, "ask", ask)
    monkeypatch.setattr(live, "synced", synced)
    recorded = {
        "symbol": "fixture",
        "windows": {
            "edge": {
                "start_utc": opened + offset,
                "end_utc_exclusive": opened + 120 - offset,
            }
        },
    }

    await live.test_each_history_minute_is_admitted_against_its_m1_bar(
        (object(), None), (None, recorded), "edge"
    )

    assert reads[live.Call.COPY_RATES_RANGE] == (
        (opened + 60) * live.NS,
        (opened + 120) * live.NS,
    )
    assert reads[live.Call.COPY_TICKS_RANGE] == (
        opened * live.NS,
        (opened + 120) * live.NS - 1,
    )


@pytest.mark.parametrize("wrong_stamp", [False, True])
async def test_generator_probe_searches_past_real_days_and_checks_marked_ticks(
    monkeypatch, wrong_stamp
):
    day = 1_793_836_800
    days = (day, day + live.DAY_S)
    bars = {
        opened: np.array(
            [(opened + 60, 100, 102, 99, 101, 10, 2, 0)],
            dtype=np.dtype(list(live.mirror.RATES.dtype)),
        )
        for opened in days
    }
    answers = {}
    for opened in days:
        ticks = np.array(
            live.generated_quotes(bars[opened][0], 1, 2),
            dtype=np.dtype(list(live.mirror.TICKS.dtype)),
        )
        if opened == day or wrong_stamp:
            ticks["time_msc"][0] += 1
        answers[opened] = SimpleNamespace(
            result=ticks,
            generated_minutes=() if opened == day else (opened + 60,),
        )
    read_days = []

    async def ranges(_session):
        return SimpleNamespace(series={live.Series.M1: SimpleNamespace(floor=day + live.MINUTE_S)})

    async def digits(_session):
        return 2

    async def spread_day(_session, _floor):
        return day

    async def m1_bars(_session, start, _end):
        return bars[start - live.MINUTE_S]

    async def synced(_session, call, **arguments):
        assert call is live.Call.COPY_TICKS_RANGE
        opened = arguments["date_from"] // live.NS
        read_days.append(opened)
        return answers[opened]

    async def info_ticks(_session, start, _end):
        opened = start // live.NS
        read_days.append(opened)
        return answers[opened].result

    def skipped(reason):
        pytest.fail(reason)

    monkeypatch.setattr(live, "ranges", ranges)
    monkeypatch.setattr(live, "symbol_digits", digits)
    monkeypatch.setattr(live, "spread_day", spread_day)
    monkeypatch.setattr(live, "m1_bars", m1_bars)
    monkeypatch.setattr(live, "synced", synced)
    monkeypatch.setattr(live, "info_ticks", info_ticks)
    monkeypatch.setattr(live, "time", SimpleNamespace(time=lambda: days[-1] + live.DAY_S))
    monkeypatch.setattr(live.pytest, "skip", skipped)

    if wrong_stamp:
        with pytest.raises(AssertionError):
            await live.test_a_generated_minute_from_the_spread_floor_matches_its_bar(
                (object(), None)
            )
    else:
        await live.test_a_generated_minute_from_the_spread_floor_matches_its_bar((object(), None))
    assert read_days == list(days)
