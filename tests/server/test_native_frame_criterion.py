"""Opt-in regression against the native history EA's frame-build criterion."""

import json
import os

import pytest
from certification import ProbeCommand, until
from test_hub_certification import live as live
from test_hub_certification import throwaway as throwaway
from test_hub_live import synced

from mt5connector.client.errors import EaError
from mt5connector.wire import calls

pytestmark = pytest.mark.skipif(
    os.environ.get("MT5_CERT_FIRST_TICK_SYMBOL") is None,
    reason="MT5_CERT_FIRST_TICK_SYMBOL is not set",
)


async def test_a_frame_reaching_the_first_tick_minute_is_built(live, throwaway):
    session, _ = live
    symbol = os.environ["MT5_CERT_FIRST_TICK_SYMBOL"]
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
    first_minute = facts["first_tick_msc"] // 60_000 * 60
    facts.update(symbol=symbol, first_tick_minute=first_minute, measurement_refusal=refusal)
    print(json.dumps(facts, sort_keys=True))
    assert facts["store_first"] * 1000 == from_msc
    assert facts["store_first"] < facts["frame_first"] <= first_minute
    assert ranges is not None, f"{refusal}; native first-tick minute {first_minute}"
    assert ranges.result.first_tick > 0
