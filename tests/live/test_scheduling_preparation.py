"""Terminal-free preparation of the custom-symbol scheduling case."""

import asyncio
from http import HTTPStatus
from types import SimpleNamespace
from unittest.mock import AsyncMock

import certification as certification_helpers
import pytest
import test_ea_scheduling as scheduling
from certification import ProbeCommand

from mt5connector.wire import binary, calls
from mt5connector.wire.push_wire import ChartRole, Stream

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("deselected", [False, True])
async def test_burst_seeds_a_held_custom_symbol_before_asking_for_its_quote(
    monkeypatch, deselected
):
    subscriptions = set()
    resumed = asyncio.Event()
    pending = asyncio.Event()
    frames = []
    quote = False
    publisher = False
    symbol = None

    async def subscribe(subscription):
        nonlocal publisher
        subscriptions.add(subscription)
        publisher = True

    async def unsubscribe(subscription):
        subscriptions.discard(subscription)

    async def deferring(call, **arguments):
        assert publisher
        if call is calls.Call.SYMBOL_INFO_TICK and not quote:
            raise RuntimeError("selected custom symbol has no current quote")
        return SimpleNamespace(result=SimpleNamespace(name=arguments["symbol"]))

    async def request(call, **arguments):
        assert call is calls.Call.SYMBOL_INFO_TICK and quote
        assert arguments["symbol"] == symbol
        pending.set()
        await resumed.wait()
        frames.append(binary.Answer(1, 0, True, 0))
        frames.extend(binary.Ticks(symbol, [None] * 1000) for _ in range(5))

    async def command(operation, named, **arguments):
        nonlocal quote, symbol
        symbol = named
        if operation is ProbeCommand.CREATE_TICKS:
            quote = not deselected
        elif operation is ProbeCommand.CREATE_EMPTY_HISTORY:
            quote = False
        elif operation is ProbeCommand.SEED_TICK:
            assert publisher and any(item.symbol == symbol for item in subscriptions)
            quote = True
        else:
            assert operation is ProbeCommand.BURST_TICKS
            assert quote and arguments["pause_terminal"]
            assert any(item.stream is Stream.TICKS for item in subscriptions)

    async def health(url):
        await pending.wait()
        return HTTPStatus.OK, {
            "result": {"pending": [{"role": ChartRole.PUBLISHER.value, "symbol": symbol}]}
        }

    async def resume():
        resumed.set()

    observed = SimpleNamespace(
        _config=SimpleNamespace(ws_url="ws://test"),
        received=SimpleNamespace(frames=frames),
        subscribe=subscribe,
        unsubscribe=unsubscribe,
        deferring=deferring,
        request=request,
    )
    throwaway = SimpleNamespace(command=command, resume_terminal=resume)
    monkeypatch.setattr(scheduling, "health", health)
    monkeypatch.setattr(certification_helpers, "chart_service", AsyncMock())
    await scheduling.test_a_five_thousand_tick_burst_keeps_reads_ahead_of_the_remaining_pushes(
        observed, throwaway
    )
    assert len(frames) == 6
    assert not subscriptions
