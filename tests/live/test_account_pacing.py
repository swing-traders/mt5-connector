"""Independent reads and order intents while a real consumer withholds its part receipt."""

import asyncio
import time
from contextlib import asynccontextmanager

import numpy as np
import pytest
import websockets
from certification import COLD_READ_SYMBOL, SAFETY_TIMEOUT_S, synced, until, with_chart_service
from test_hub_live import DAY_S, MAGIC, SYMBOL, verdict_of
from test_spawner_live import scenario as scenario

from functional.categories import Category
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import (
    BracketKind,
    ChartRole,
    CommandKind,
    CommandSide,
    CommandSlot,
    Stream,
    Subscription,
)

pytestmark = pytest.mark.category(Category.COLD_HISTORY, order=3)


async def answer(reader, request_id):
    while True:
        frame = binary.decode(
            await asyncio.wait_for(reader.recv(), SAFETY_TIMEOUT_S), binary.Sender.HUB
        )
        if isinstance(frame, binary.Answer):
            assert frame.request_id == request_id, frame
            return frame


async def request(reader, request_id, call, **arguments):
    count, body = calls.encode_arguments(calls.CALLS[call], arguments)
    await reader.send(binary.encode(binary.Request(request_id, call, count, body)))


@asynccontextmanager
async def held_part(url, call, **arguments):
    async with websockets.connect(url, max_size=None) as reader:
        await reader.send(binary.encode(binary.AdapterHello()))
        await request(reader, 1, call, **arguments)
        if calls.CALLS[call].role is ChartRole.HISTORY:
            first = await with_chart_service(url, answer(reader, 1))
        else:
            first = await answer(reader, 1)
        assert first.error is None and first.part == 0, first
        try:
            yield reader, first
        finally:
            await reader.send(binary.encode(binary.Cancel(1)))


async def test_pacing_history_answers_b_while_a_withholds_its_receipt(scenario):
    session, _, _, url = scenario
    await with_chart_service(url, synced(session, calls.Call.RANGES, symbol=COLD_READ_SYMBOL))
    end = int(time.time()) // 60 * 60 - 900
    window = {
        "symbol": COLD_READ_SYMBOL,
        "timeframe": mirror.TIMEFRAME_M1,
        "date_from": (end - 365 * DAY_S) * 1_000_000_000,
        "date_to": end * 1_000_000_000,
    }
    expected = (
        await with_chart_service(url, synced(session, calls.Call.COPY_RATES_RANGE, **window))
    ).result
    assert len(expected) > calls.PART_BYTES // binary.RATES.size, len(expected)
    async with held_part(url, calls.Call.COPY_RATES_RANGE, **window) as (reader, first):
        assert not first.last, first
        narrow = {**window, "date_from": (end - DAY_S) * 1_000_000_000}
        b = (
            await with_chart_service(url, synced(session, calls.Call.COPY_RATES_RANGE, **narrow))
        ).result
        closes = expected["time_close"].astype(object) * 1_000_000_000
        np.testing.assert_array_equal(
            b, expected[(closes >= narrow["date_from"]) & (closes <= narrow["date_to"])]
        )
        # An answer on A's connection is an ordering barrier; another part of request 1 fails.
        await request(reader, 2, calls.Call.ACCOUNT_INFO)
        barrier = await answer(reader, 2)
        assert barrier.error is None, barrier
        await reader.send(binary.encode(binary.Receipt(2, barrier.part)))


async def test_account_pacing_keeps_account_fill_and_order_intents_independent(scenario):
    await account_pacing(scenario, require_multipart=False)


async def account_pacing(scenario, *, require_multipart=True):
    session, owner, _, url = scenario
    await session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    info = (
        await with_chart_service(url, session.deferring(calls.Call.SYMBOL_INFO, symbol=SYMBOL))
    ).result
    position = None

    async def verdict(answered):
        (row,) = answered.result
        assert row.error == 0 and row.result["retcode"] == mirror.TRADE_RETCODE_PLACED, row
        event = await owner.first(verdict_of(row.result["request_id"]), SAFETY_TIMEOUT_S)
        assert event.result["retcode"] in (
            mirror.TRADE_RETCODE_DONE,
            mirror.TRADE_RETCODE_DONE_PARTIAL,
            mirror.TRADE_RETCODE_NO_CHANGES,
        ), event
        return event

    try:
        async with held_part(
            url, calls.Call.HISTORY_DEALS_GET, date_from=0, date_to=int(time.time()) + DAY_S
        ) as (reader, first):
            if require_multipart:
                assert not first.last, "account-pacing requires multipart deal history"
            else:
                print(
                    f"Whole account history: {first.count} records in the first part; "
                    f"part allowance {calls.PART_BYTES} bytes; last={first.last}. "
                    "A single final part leaves the held-credit clause to its offline proof.",
                    flush=True,
                )
            account = (await session.deferring(calls.Call.ACCOUNT_INFO)).result
            assert account.trade_allowed
            filled = await verdict(
                await session.submit(
                    symbol=SYMBOL,
                    magic=MAGIC,
                    comment="paced-submit",
                    side=CommandSide.BUY,
                    kind=CommandKind.MARKET,
                    volume=info.volume_min,
                    price=0.0,
                    trigger=0.0,
                    expiry=0,
                    deviation=50,
                )
            )
            deals = (
                await session.deferring(calls.Call.HISTORY_DEALS_GET, ticket=filled.result["deal"])
            ).result
            assert len(deals) == 1 and deals[0].ticket == filled.result["deal"]

            async def positions():
                return [
                    row
                    for row in (
                        await session.deferring(calls.Call.POSITIONS_GET, symbol=SYMBOL)
                    ).result
                    if row.magic == MAGIC and row.identifier == deals[0].position_id
                ]

            position = (
                await until(
                    positions,
                    lambda rows: len(rows) == 1,
                    SAFETY_TIMEOUT_S,
                    "the submitted position",
                )
            )[0]
            bracket = await session.bracket(
                symbol=SYMBOL,
                magic=MAGIC,
                position=position.identifier,
                slot=CommandSlot.SL,
                generation=1,
                sl=0.0,
                tp=0.0,
                expected_sl=0.0,
                expected_tp=0.0,
                kind=BracketKind.CLEAR,
                volume=0.0,
            )
            assert len(bracket.result) == 1
            assert bracket.result[0].error or bracket.result[0].result["retcode"] > 0
            if bracket.result[0].result["retcode"] == mirror.TRADE_RETCODE_PLACED:
                await owner.first(
                    verdict_of(bracket.result[0].result["request_id"]), SAFETY_TIMEOUT_S
                )
            cancelled = await session.cancel(symbol=SYMBOL, magic=MAGIC, tickets=(2**63 - 1,))
            assert len(cancelled.result) == 1
            assert cancelled.result[0].error or cancelled.result[0].result["retcode"] > 0
            outcomes = (
                await session.deferring(
                    calls.Call.OUTCOMES,
                    symbol=SYMBOL,
                    request_ids=(filled.result["request_id"],),
                )
            ).result
            assert len(outcomes) == 1 and outcomes[0].result == filled.result
            await request(reader, 2, calls.Call.ACCOUNT_INFO)
            barrier = await answer(reader, 2)
            assert barrier.error is None, barrier
            await reader.send(binary.encode(binary.Receipt(2, barrier.part)))
    finally:
        try:
            held = (await session.deferring(calls.Call.POSITIONS_GET, symbol=SYMBOL)).result
            for position in held:
                if position.magic != MAGIC:
                    continue
                await verdict(
                    await session.close(
                        symbol=SYMBOL,
                        magic=MAGIC,
                        comment="paced-close",
                        position=position.identifier,
                        side=CommandSide.SELL,
                        volume=position.volume,
                        deviation=50,
                    )
                )
        finally:
            await session.unsubscribe(Subscription(Stream.TRADE_TRANSACTIONS))
