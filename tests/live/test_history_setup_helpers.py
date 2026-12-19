"""Cold-history helpers inspect the image's terminal directory without a running terminal."""

import subprocess
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import numpy as np
import pytest
import test_account_pacing as pacing
import test_history_busy as history_busy
import test_hub_live as live_history
import test_spawner_live as spawner
from certification import COLD_READ_SYMBOL, PAUSED_READ_SYMBOL

from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.history_wire import BARS

pytestmark = pytest.mark.unit


@pytest.fixture
def terminal_files(tmp_path, monkeypatch):
    prefix = tmp_path / "wine"
    monkeypatch.setenv("WINEPREFIX", str(prefix))
    return prefix / "drive_c/Program Files/MetaTrader 5/Bases"


@pytest.fixture
def control():
    async def run(*arguments):
        assert arguments[:3] == ("exec", "fixture", "python3")
        completed = subprocess.run(
            [sys.executable, *arguments[3:]],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
            timeout=10,
        )
        return completed.stdout

    return SimpleNamespace(container="fixture", run=run, observations=AsyncMock(return_value=[]))


@pytest.mark.parametrize("symbol", [COLD_READ_SYMBOL, PAUSED_READ_SYMBOL])
@pytest.mark.parametrize("stored", [None, "history/{symbol}/M1.hcc", "ticks/{symbol}/month.tkc"])
async def test_cold_symbol_checks_the_terminal_files(
    terminal_files, control, monkeypatch, symbol, stored
):
    monkeypatch.setattr(
        history_busy,
        "ask",
        AsyncMock(
            return_value=SimpleNamespace(
                result=[SimpleNamespace(name=symbol, trade_mode=mirror.SYMBOL_TRADE_MODE_FULL)]
            )
        ),
    )
    session = SimpleNamespace(received=SimpleNamespace(frames=[object()], handed=[1]))
    if stored is not None:
        path = terminal_files / "broker" / stored.format(symbol=symbol)
        path.parent.mkdir(parents=True)
        path.write_bytes(b"stored history")
        with pytest.raises(AssertionError, match="symbol never read"):
            await history_busy.cold_symbol(session, control, symbol)
    else:
        assert await history_busy.cold_symbol(session, control, symbol) == symbol
        assert session.received.frames == []
        assert session.received.handed == []


async def test_never_charted_selects_a_symbol_without_stored_bars(
    terminal_files, control, monkeypatch
):
    path = terminal_files / "broker/history/USED/M1.hcc"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"stored bars")
    monkeypatch.setattr(
        spawner.certification_cases, "symbols_for", AsyncMock(return_value=["USED", "CLEAN"])
    )

    assert await spawner.never_charted(object(), control) == "CLEAN"


async def test_pacing_case_reads_nanosecond_windows_by_close(monkeypatch):
    now = 1_800_000_000
    end = now // 60 * 60 - 900
    count = calls.PART_BYTES // binary.RATES.size + 2
    rows = np.zeros(count, dtype=np.dtype(list(BARS.dtype)))
    rows["time_close"] = np.arange(end - (count - 1) * 60, end + 1, 60)
    rows["time"] = rows["time_close"] - 60

    async def synced(_session, call, **arguments):
        if call is calls.Call.RANGES:
            return SimpleNamespace(result=calls.Ranges(100_000, {}))
        assert call is calls.Call.COPY_RATES_RANGE
        closes = rows["time_close"].astype(object) * 1_000_000_000
        selected = rows[(closes >= arguments["date_from"]) & (closes <= arguments["date_to"])]
        return SimpleNamespace(result=selected)

    async def chart_service(_url, operation):
        return await operation

    @asynccontextmanager
    async def held_part(_url, _call, **_arguments):
        reader = SimpleNamespace(
            send=AsyncMock(),
            recv=AsyncMock(return_value=binary.encode(binary.Answer(2, 0, True, 0))),
        )
        yield reader, binary.Answer(1, 0, False, 0)

    monkeypatch.setattr(pacing.time, "time", lambda: now)
    monkeypatch.setattr(pacing, "synced", synced)
    monkeypatch.setattr(pacing, "with_chart_service", chart_service)
    monkeypatch.setattr(pacing, "held_part", held_part)

    await pacing.test_pacing_history_answers_b_while_a_withholds_its_receipt(
        (object(), None, None, "fixture")
    )


async def test_spread_search_includes_the_bar_closing_at_the_floor(monkeypatch):
    day = live_history.DAY_S
    rows = np.zeros(3, dtype=np.dtype(list(BARS.dtype)))
    rows["time_close"] = [2 * day, 2 * day + 60, 3 * day + 60]
    rows["time"] = rows["time_close"] - 60
    rows["spread"] = 1

    async def bars(_session, start, end):
        return rows[(rows["time_close"] >= start) & (rows["time_close"] <= end)]

    monkeypatch.setattr(live_history, "m1_bars", bars)
    monkeypatch.setattr(live_history.time, "time", lambda: 3 * day)

    assert await live_history.spread_day(object(), 2 * day) == day
