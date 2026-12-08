"""The shared spawner terminal's history reads, on the fixed history symbols, before any chart case.

Collected first by its name, so each symbol is still cold on the run's fresh volume.
"""

import json
import re
import time

import test_ea_scheduling as scheduling
import test_history_busy as history_busy
import test_hub_certification as certification_cases
from certification import COLD_READ_SYMBOL, synced, until
from test_first_tick import (
    test_the_stores_first_tick_is_measured_against_the_m1_frame as native_first_tick_case,
)
from test_hub_live import CLOCK
from test_spawner_live import scenario as scenario

from mt5connector.wire import binary, calls


async def test_cold_production_first_tick_matches_native_oracle(scenario, monkeypatch):
    session, _, control, _ = scenario
    observed = scheduling.ObservedSession()
    await observed.connect()
    try:
        symbol = await history_busy.cold_symbol(observed, control, COLD_READ_SYMBOL)
        since = time.time()
        async with certification_cases.resync_then_fresh_publisher(session, control):
            answer = await synced(observed, calls.Call.RANGES, symbol=symbol)
        oracle = await until(
            lambda: control.first_tick(symbol, from_msc=1),
            lambda value: value["last_error"] == 0,
            1800,
            "the settled first-tick oracle",
        )
        assert answer.result.first_tick > 0
        assert CLOCK.to_broker(answer.result.first_tick) == oracle["first_tick_msc"] // 1000
        log = await control.caught_up_log(since)
        timings = re.findall(r"reads READ_FIRST_TICK .*? in ([0-9.]+) s", log)
        assert timings and all(float(value) <= 10 for value in timings), log
        assert "pong is overdue" not in log, log
        assert "ticks: slow tick:" in log and "PASS_" in log and " ms (" in log, log
        bounds = {
            frame.bound_s for frame in observed.received.frames if isinstance(frame, binary.Busy)
        }
        assert (
            {history_busy.QUEUE_BUSY_S, history_busy.CALL_BUSY_S}
            <= bounds
            <= {
                history_busy.QUEUE_BUSY_S,
                history_busy.CALL_BUSY_S,
                history_busy.WAIT_BUSY_S,
                35,
            }
        ), bounds
        monkeypatch.setenv("MT5_CERT_FIRST_TICK_SYMBOL", symbol)
        monkeypatch.setenv("MT5_CERT_FIRST_TICK_FROM_MSC", "1")
        await native_first_tick_case((observed, observed.received), control)
        print(
            json.dumps(
                {
                    "symbol": symbol,
                    "first_tick": answer.result.first_tick,
                    "oracle": oracle,
                    "read_seconds": timings,
                }
            ),
            flush=True,
        )
    finally:
        await observed.disconnect()


async def test_paused_history_recovers_within_its_bound(scenario):
    _, _, control, _ = scenario
    observed = scheduling.ObservedSession()
    await observed.connect()
    try:
        await history_busy.test_a_paused_history_call_expires_at_its_own_busy_bound(
            observed, control
        )
    finally:
        await observed.disconnect()
