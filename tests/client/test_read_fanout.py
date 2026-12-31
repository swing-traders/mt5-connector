"""A failed read ends its sibling work without changing the exception the caller catches."""

import asyncio

import pytest
from exec_harness import build, ours_deal, ours_order
from test_execution_reports import fill_reports
from test_instrument_definitions import provider_for
from venue_doubles import SymbolVenue, symbol_info

from mt5connector.client import errors
from mt5connector.client.concurrency import _fan_out
from mt5connector.wire import calls, mirror


async def test_cancellation_cleanup_cannot_replace_the_original_read_failure():
    started = asyncio.Event()
    first = None
    original_failure = ValueError("second input")

    async def first_read():
        nonlocal first
        first = asyncio.current_task()
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise errors.MT5InstrumentError("first input") from None

    async def second_read():
        await started.wait()
        raise original_failure

    try:
        with pytest.raises(ValueError, match="second input") as refused:
            await _fan_out(first_read(), second_read())
        assert refused.value is original_failure
        assert isinstance(first.exception(), errors.MT5InstrumentError)
    finally:
        if first is not None and not first.done():
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)


async def test_definitions_answered_in_reverse_return_in_input_order():
    venue = SymbolVenue()
    for symbol in ("EURUSD", "GBPUSD"):
        venue.add(symbol_info(name=symbol), bid=1.08, ask=1.09)
    provider = provider_for(venue, "EURUSD", "GBPUSD")
    original = venue.request
    second_answered = asyncio.Event()

    async def request(call, **arguments):
        if call is calls.Call.SYMBOL_INFO and arguments["symbol"] == "EURUSD":
            await second_answered.wait()
            return await original(call, **arguments)
        answered = await original(call, **arguments)
        if call is calls.Call.SYMBOL_INFO and arguments["symbol"] == "GBPUSD":
            second_answered.set()
        return answered

    venue.request = request
    instruments = await asyncio.wait_for(provider._load(["EURUSD", "GBPUSD"]), 1)

    assert [instrument.raw_symbol.value for instrument in instruments] == ["EURUSD", "GBPUSD"]


async def test_a_refused_definition_cancels_a_siblings_unbounded_deferrals():
    venue = SymbolVenue()
    for symbol in ("EURUSD", "GBPUSD"):
        venue.add(symbol_info(name=symbol), bid=1.08, ask=1.09)
    provider = provider_for(venue, "EURUSD", "GBPUSD")
    original = venue.request
    asked_twice = asyncio.Event()
    sibling = None
    asks = 0

    async def request(call, **arguments):
        nonlocal sibling, asks
        if call is calls.Call.SYMBOL_INFO:
            if arguments["symbol"] == "EURUSD":
                await asked_twice.wait()
                raise errors.MT5InstrumentError("definition refused")
            else:
                sibling = asyncio.current_task()
                asks += 1
                if asks == 2:
                    asked_twice.set()
                raise errors.NoPublisher("publisher not ready", 0, 0.005)
        return await original(call, **arguments)

    venue.request = request
    try:
        with pytest.raises(errors.MT5InstrumentError, match="definition refused"):
            await asyncio.wait_for(provider._load(["EURUSD", "GBPUSD"]), 1)
        assert sibling.cancelled()
        assert asks == 2
    finally:
        if sibling is not None and not sibling.done():
            sibling.cancel()
            await asyncio.gather(sibling, return_exceptions=True)


async def test_fill_reports_cover_a_window_larger_than_the_ea_can_serve_in_one_deadline(exec_venue):
    h = build(exec_venue)
    await h.connect()
    tickets = range(7001, 7351)
    h.venue.history_deals_get.return_value = tuple(
        ours_deal(ticket=ticket, order=ticket + 2000, position_id=ticket + 2000)
        for ticket in reversed(tickets)
    )
    h.venue.history_orders_get.side_effect = lambda *, ticket: (
        ours_order(ticket=ticket, state=mirror.ORDER_STATE_FILLED, volume_current=0.0),
    )
    original_request = h.push.request
    queue = asyncio.Lock()
    elapsed_ms = 0

    async def request(call, **arguments):
        nonlocal elapsed_ms
        if call not in (calls.Call.ORDERS_GET, calls.Call.HISTORY_ORDERS_GET):
            return await original_request(call, **arguments)

        admitted_ms = elapsed_ms
        async with queue:
            await asyncio.sleep(0)
            elapsed_ms += 16
            if elapsed_ms - admitted_ms > calls.READ_DEADLINE_S * 1000:
                raise errors.HubTimeout("order lookup exceeded its deadline in the EA queue", 0)
            return await original_request(call, **arguments)

    h.push.request = request
    reports = await fill_reports(h)

    assert [report.trade_id.value for report in reports] == [str(ticket) for ticket in tickets]


async def test_a_failed_fill_report_cancels_other_reports_before_their_next_read(exec_venue):
    h = build(exec_venue)
    await h.connect()
    h.venue.history_deals_get.return_value = (
        ours_deal(ticket=7001, order=9001),
        ours_deal(ticket=7002, order=9002),
    )
    original_report = h.client._fill_report
    original_request = h.push.request
    reading = asyncio.Event()
    release = asyncio.Event()
    sibling = None

    async def report(deal, owner):
        nonlocal sibling
        if deal.ticket == 7001:
            await reading.wait()
            raise errors.MT5InstrumentError("fill refused")
        else:
            sibling = asyncio.current_task()
            return await original_report(deal, owner)

    async def request(call, **arguments):
        if call is calls.Call.ORDERS_GET and arguments.get("ticket") == 9002:
            reading.set()
            await release.wait()
        return await original_request(call, **arguments)

    h.client._fill_report = report
    h.push.request = request
    try:
        with pytest.raises(errors.MT5InstrumentError, match="fill refused"):
            await asyncio.wait_for(fill_reports(h), 1)
        assert sibling.cancelled()
        h.venue.orders_get.assert_not_called()
        h.venue.history_orders_get.assert_not_called()
    finally:
        release.set()
        if sibling is not None and not sibling.done():
            sibling.cancel()
            await asyncio.gather(sibling, return_exceptions=True)
