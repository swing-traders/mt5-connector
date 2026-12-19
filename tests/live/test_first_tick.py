"""Explicit first-tick discovery compared with the native read."""

import json
import os

import pytest
from certification import ProbeCommand, assert_history_symbol, until
from test_hub_certification import live as live
from test_hub_certification import throwaway as throwaway
from test_hub_live import CLOCK, synced

from mt5connector.wire import calls

pytestmark = pytest.mark.skipif(
    os.environ.get("MT5_CERT_FIRST_TICK_SYMBOL") is None,
    reason="MT5_CERT_FIRST_TICK_SYMBOL is not set",
)


async def the_stores_first_tick_matches_the_native_read(live, throwaway):
    session, _ = live
    symbol = os.environ["MT5_CERT_FIRST_TICK_SYMBOL"]
    assert_history_symbol(symbol)
    from_msc = int(os.environ["MT5_CERT_FIRST_TICK_FROM_MSC"])
    ranges = await synced(session, calls.Call.RANGES, symbol=symbol)
    await throwaway.command(ProbeCommand.SELECT_SYMBOL, symbol)
    facts = await until(
        lambda: throwaway.first_tick(symbol, from_msc=from_msc),
        lambda value: value["last_error"] == 0 and value["first_tick_msc"] > 0,
        calls.HISTORY_BUSY_S,
        "the native first tick",
    )
    facts.update(symbol=symbol)
    print(json.dumps(facts, sort_keys=True))
    assert facts["first_tick_msc"] >= from_msc
    assert ranges.result.first_tick == CLOCK.to_utc(facts["first_tick_msc"] // 1000)
