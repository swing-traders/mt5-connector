"""Native first-tick evidence for a history frame's store-date refusal."""

import json
import os

import pytest
from certification import ProbeCommand, assert_history_symbol, until
from test_hub_certification import live as live
from test_hub_certification import throwaway as throwaway
from test_hub_live import synced

from mt5connector.client.errors import EaError
from mt5connector.wire import calls

pytestmark = pytest.mark.skipif(
    os.environ.get("MT5_CERT_FIRST_TICK_SYMBOL") is None,
    reason="MT5_CERT_FIRST_TICK_SYMBOL is not set",
)


async def test_the_stores_first_tick_is_measured_against_the_m1_frame(live, throwaway):
    session, _ = live
    symbol = os.environ["MT5_CERT_FIRST_TICK_SYMBOL"]
    assert_history_symbol(symbol)
    from_msc = int(os.environ["MT5_CERT_FIRST_TICK_FROM_MSC"])
    refusal = ""
    ranges = None
    try:
        ranges = await synced(
            session, calls.Call.RANGES, symbol=symbol, source=calls.Source.TERMINAL
        )
    except EaError as error:
        refusal = str(error)
    await throwaway.command(ProbeCommand.SELECT_SYMBOL, symbol)
    facts = await until(
        lambda: throwaway.first_tick(symbol, from_msc=from_msc),
        lambda value: value["last_error"] == 0
        and value["first_tick_msc"] > 0
        and value["frame_first"] > 0
        and value["store_first"] > 0,
        calls.HISTORY_BUSY_S,
        "the native first tick and M1/store dates",
    )
    facts.update(symbol=symbol, measurement_refusal=refusal)
    facts["ticks_precede_frame"] = facts["first_tick_msc"] < facts["frame_first"] * 1000
    print(json.dumps(facts, sort_keys=True))
    assert facts["first_tick_msc"] >= from_msc
    first_minute = facts["first_tick_msc"] // 60_000 * 60
    assert facts["frame_first"] <= first_minute, facts
    assert ranges is not None, (refusal, facts)
    assert ranges.result.first_tick > 0
