"""Per-call busy and a paused terminal on a fresh owned history volume."""

import asyncio
import json
import re
import time

import pytest
from certification import (
    COLD_READ_SYMBOL,
    PAUSED_READ_SYMBOL,
    SAFETY_TIMEOUT_S,
    assert_history_symbol,
    listed_charts,
    synced,
    until,
    with_chart_service,
)
from test_ea_scheduling import observed as observed
from test_hub_certification import throwaway as throwaway
from test_hub_live import SYMBOL, ask

from mt5connector.client.errors import EaGone, HubTimeout
from mt5connector.wire import binary, calls, mirror

pytestmark = pytest.mark.skipif(SYMBOL is None, reason="MT5_LIVE_HUB_SYMBOL is not set")

# The EA-wide busies the history EA sends before a series call and before a polling or pacing
# sleep.
CALL_BUSY_S = 180
WAIT_BUSY_S = 16


async def cold_symbol(session, control, symbol):
    assert_history_symbol(symbol)
    listing = {row.name: row for row in (await ask(session, calls.Call.SYMBOLS_GET)).result}
    assert (
        symbol in listing and listing[symbol].trade_mode == mirror.SYMBOL_TRADE_MODE_FULL
    ), f"{symbol} is not a fully tradable symbol of this login"
    assert symbol not in listed_charts(await control.observations()).values(), symbol
    saved = json.loads(
        await control.run(
            "exec",
            control.container,
            "python3",
            "-c",
            "import json,os,sys; "
            "from mt5connector.server.settings import read_hub_settings; "
            "root=read_hub_settings(os.environ).history_store; symbol=sys.argv[1]; "
            "print(json.dumps({'ticks':list(map(str,root.glob('*/ticks/'+symbol+'/*.tkc'))),"
            "'bars':list(map(str,root.glob('*/history/'+symbol+'/*')))}))",
            symbol,
        )
    )
    assert not saved["ticks"] and not saved["bars"], (
        "the per-call busy case requires a symbol never read on its fresh volume",
        saved,
    )
    session.received.frames.clear()
    session.received.handed.clear()
    return symbol


def busy_records(session):
    return [
        (at, frame.request_id, frame.bound_s)
        for at, frame in zip(session.received.handed, session.received.frames, strict=True)
        if isinstance(frame, binary.Busy)
    ]


async def test_a_cold_measurement_poll_keeps_its_request_with_bounded_busy(observed, throwaway):
    symbol = await cold_symbol(observed, throwaway, COLD_READ_SYMBOL)
    answered = await with_chart_service(
        observed._config.ws_url, synced(observed, calls.Call.RANGES, symbol=symbol)
    )
    assert answered.result.first_tick > 0
    records = busy_records(observed)
    bounds = [bound for _, _, bound in records]
    print(json.dumps({"symbol": symbol, "hub_busy_frames": records}))
    assert CALL_BUSY_S in bounds, records
    assert max(bounds) <= CALL_BUSY_S, records
    first_series = bounds.index(CALL_BUSY_S)
    assert any(
        0 <= bound <= WAIT_BUSY_S + calls.BUSY_MARGIN_S for bound in bounds[first_series + 1 :]
    ), f"no polling busy within the pacing bound and margin: {records}"


async def test_a_paused_history_call_expires_at_its_own_busy_bound(observed, throwaway):
    symbol = await cold_symbol(observed, throwaway, PAUSED_READ_SYMBOL)
    since = time.time()
    # The busy wait watches chart service; the read must outlive the deliberate spawner outage.
    pending = asyncio.create_task(synced(observed, calls.Call.RANGES, symbol=symbol))
    stopped = False
    try:
        busy = await with_chart_service(
            observed._config.ws_url,
            observed.received.first(
                lambda frame: isinstance(frame, binary.Busy) and frame.bound_s == CALL_BUSY_S,
                calls.HISTORY_BUSY_S,
            ),
        )
        assert not pending.done(), "the fresh call returned before the pause could exercise it"
        assert 0 < busy.bound_s <= CALL_BUSY_S
        await throwaway.run(
            "exec",
            throwaway.container,
            "/bin/sh",
            "-ec",
            "found=0; for p in /proc/[0-9]*; do "
            'if head -z -n 1 "$p/cmdline" 2>/dev/null | grep -ziq "terminal64[.]exe$"; then '
            'kill -STOP "${p#/proc/}"; found=1; fi; done; test "$found" = 1',
        )
        stopped = True
        assert not pending.done(), "the cold call completed before the terminal was paused"

        with pytest.raises((HubTimeout, EaGone)):
            await asyncio.wait_for(asyncio.shield(pending), SAFETY_TIMEOUT_S)
        connected = re.compile(rf"history EA for {re.escape(symbol)} connected: (.+)$")
        log = await throwaway.logs(since)
        endpoint = next(
            match.group(1)
            for line in reversed(log.splitlines())
            if (match := connected.search(line)) is not None
        )

        async def closed():
            return await throwaway.logs(since)

        await until(
            closed,
            lambda text: f"closing connection {endpoint}: its pong is overdue" in text,
            SAFETY_TIMEOUT_S,
            "the paused history EA's overdue-pong close",
        )
        print(json.dumps({"symbol": symbol, "hub_busy_frames": busy_records(observed)}))
    finally:
        if stopped:
            await throwaway.run(
                "exec",
                throwaway.container,
                "/bin/sh",
                "-ec",
                "found=0; for p in /proc/[0-9]*; do "
                'if head -z -n 1 "$p/cmdline" 2>/dev/null | grep -ziq "terminal64[.]exe$"; then '
                'kill -CONT "${p#/proc/}"; found=1; fi; done; test "$found" = 1',
            )
        if not pending.done():
            pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
    assert (await synced(observed, calls.Call.RANGES, symbol=symbol)).result.first_tick > 0
    bounds = [bound for _, _, bound in busy_records(observed)]
    assert CALL_BUSY_S in bounds, bounds
    assert max(bounds) <= CALL_BUSY_S, bounds
