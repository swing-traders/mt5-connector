"""The hub's order path: every order to the login's execution EA or refused not_served at once and
never sent later, no publisher a prerequisite or a delay, and every order event from the execution
EA alone."""

import asyncio
import logging

import pytest
from ea_wire import (
    FakeEa,
    answer,
    arguments_of,
    command_row,
    decode_to_ea,
    submit_intent,
    zeroed,
)
from hub_doubles import (
    MAX_AGE_S,
    SAFETY_TIMEOUT_S,
    Consumer,
    Peer,
    controlled_clock,
    eventually,
    health,
    run_hub,
    sample,
    settings,
    settle,
    verified,
    verified_by,
)
from mirror_samples import CLOCK

from mt5connector.server import ws_server
from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.binary import ErrorKind
from mt5connector.server.wire.history_wire import Series
from mt5connector.server.wire.push_wire import (
    ChartRole,
    Stream,
    Subscription,
    TransactionType,
)

Call = calls.Call
ACCOUNT_OPEN = binary.OpenChart(ChartRole.ACCOUNT, "EURUSD")
EXECUTION_OPEN = binary.OpenChart(ChartRole.EXECUTION, "EURUSD")
SENT = [command_row(41)]


def transaction(symbol="EURUSD", kind=TransactionType.DEAL_ADD, request_symbol=""):
    return binary.TradeTransaction(
        zeroed(binary.TRADE_TRANSACTION, deal=7001, order=9001, symbol=symbol, type=int(kind)),
        zeroed(binary.TRADE_REQUEST, symbol=request_symbol),
        zeroed(binary.TRADE_RESULT, request_id=41),
        zeroed(binary.BRACKET_RECORD),
    )


def execution_served(port: int) -> bool:
    return health(port)[1]["result"]["execution"]


async def fence_output(ea: FakeEa, consumer: Consumer):
    """The next valid request or chart open follows every earlier frame in the EA's queue."""
    if ea.chart_role is ChartRole.SPAWNER:
        await consumer.subscribed(900, Subscription(Stream.TICKS, "FENCE"))
        assert await ea.received(timeout=SAFETY_TIMEOUT_S) == binary.OpenChart(
            ChartRole.PUBLISHER, "FENCE"
        )
    else:
        if ea.chart_role is ChartRole.EXECUTION:
            call = Call.OUTCOMES
            arguments = {"symbol": "FENCE", "request_ids": (999,)}
        else:
            call = Call.SYMBOL_INFO_TICK
            arguments = {"symbol": ea.symbol}
        await consumer.ask(999, call, **arguments)
        request = await ea.received(timeout=SAFETY_TIMEOUT_S)
        assert isinstance(request, binary.Request)
        assert arguments_of(request) == (call, arguments)


def refused_now(reply: binary.Answer, request_id: int) -> None:
    assert (reply.request_id, reply.last, reply.count) == (request_id, True, 0)
    assert reply.error.kind is ErrorKind.NOT_SERVED
    assert reply.error.retry_after_ms is None


# ── Refused now, never sent later ─────────────────────────────────────────────


async def test_an_order_with_no_execution_ea_is_refused_at_once_and_never_sent_once_it_connects():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        spawner.ignored = frozenset({ACCOUNT_OPEN})
        consumer = await Consumer.connect(port)

        await consumer.ask(1, Call.SUBMIT, **submit_intent())
        reply = await consumer.received(timeout=SAFETY_TIMEOUT_S)
        requested = await spawner.received()
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        await eventually(lambda: execution_served(port))

        refused_now(reply, 1)
        assert reply.error.message == "no execution EA is connected; chart requested"
        assert requested == EXECUTION_OPEN
        await fence_output(execution, consumer)
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


async def test_an_order_under_an_unverified_clock_is_refused_and_never_sent_once_it_verifies():
    hub, server, port = await run_hub()
    spawner = await FakeEa.connect(port, ChartRole.SPAWNER, "EURUSD")
    spawner.ignore(frozenset({ACCOUNT_OPEN, EXECUTION_OPEN}))
    execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
    consumer = await Consumer.connect(port)

    await consumer.ask(1, Call.SUBMIT, **submit_intent())
    reply = await consumer.received()
    async with verified_by(spawner):
        await fence_output(execution, consumer)

    refused_now(reply, 1)
    assert reply.error.message == "the broker clock is not verified"
    await consumer.close()
    await execution.close()
    await spawner.close()
    server.close()


async def test_an_order_under_an_unverified_clock_with_no_execution_ea_requests_its_chart():
    hub, server, port = await run_hub()
    spawner = await FakeEa.connect(port, ChartRole.SPAWNER, "EURUSD")
    assert await spawner.received() == ACCOUNT_OPEN
    assert await spawner.received() == EXECUTION_OPEN
    consumer = await Consumer.connect(port)

    await consumer.ask(1, Call.SUBMIT, **submit_intent())
    reply = await consumer.received()
    requested = await spawner.received()

    refused_now(reply, 1)
    assert reply.error.message == "the broker clock is not verified"
    assert requested == EXECUTION_OPEN
    await consumer.close()
    await spawner.close()
    server.close()


async def test_an_order_while_the_execution_chart_failed_is_refused_at_once_and_never_sent_later(
    caplog,
):
    caplog.set_level(logging.WARNING, logger="mt5connector.server.ws_server")
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        await spawner.send(binary.ChartFailed(ChartRole.EXECUTION, "EURUSD", 4301))
        await eventually(
            lambda: any("cannot open the execution chart" in m for m in caplog.messages)
        )

        await consumer.ask(1, Call.SUBMIT, **submit_intent())
        reply = await consumer.received()
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        await eventually(lambda: execution_served(port))

        refused_now(reply, 1)
        assert reply.last_error == 4301
        assert reply.error.message == "the execution chart failed to open: MQL5 error 4301"
        await fence_output(execution, consumer)
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


async def test_an_order_after_the_execution_eas_keepalive_expired_is_refused_and_never_sent_later(
    monkeypatch,
):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 1)
    hub = ws_server.Hub(CLOCK, settings())
    spawner, account, execution, consumer = Peer(), Peer(), Peer(deaf=True), Peer()
    peers = [spawner, account, execution, consumer]
    tasks = [asyncio.create_task(hub.handler(peer)) for peer in peers]
    spawner.put_ea(binary.EaHello(ChartRole.SPAWNER, "EURUSD"))
    account.put_ea(binary.EaHello(ChartRole.ACCOUNT, "EURUSD"))
    execution.put_ea(binary.EaHello(ChartRole.EXECUTION, "EURUSD"))
    consumer.put_frame(binary.AdapterHello())
    for _ in range(8):
        spawner.put_ea(sample("EURUSD"))
        await asyncio.sleep(MAX_AGE_S / 4)
    clock = controlled_clock(monkeypatch)
    await clock.advance(1)
    await clock.advance(3.001)
    opens_before = len(spawner.sent)

    count, body = calls.encode_arguments(calls.CALLS[Call.SUBMIT], submit_intent())
    consumer.put_frame(binary.Request(1, Call.SUBMIT, count, body))
    await settle()
    reply = binary.decode(consumer.sent[-1], binary.Sender.HUB)
    returned = Peer()
    tasks.append(asyncio.create_task(hub.handler(returned)))
    returned.put_ea(binary.EaHello(ChartRole.EXECUTION, "EURUSD"))
    await settle()

    assert execution.closed[1] == "keepalive ping timeout"
    refused_now(reply, 1)
    assert [decode_to_ea(raw) for raw in spawner.sent[opens_before:]] == [EXECUTION_OPEN]
    assert [raw for raw in returned.sent if raw[1] == binary.FrameKind.REQUEST] == []
    for peer in [*peers, returned]:
        await peer.close()
    monkeypatch.undo()
    await asyncio.wait_for(asyncio.gather(*tasks), timeout=2)


async def test_an_order_to_the_execution_ea_under_an_ea_wide_hold_is_refused_and_never_sent():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        spawner.ignored = frozenset({ACCOUNT_OPEN, EXECUTION_OPEN})
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        await eventually(lambda: execution_served(port))
        consumer = await Consumer.connect(port)
        await execution.send(binary.Busy(calls.EA_BUSY_ID, 180))
        # A read sent to the EA under its hold is held, which the node is told.
        await consumer.ask(1, Call.OUTCOMES, symbol="EURUSD", request_ids=(41,))
        assert arguments_of(await execution.request())[0] is Call.OUTCOMES
        held = await consumer.received()
        assert isinstance(held, binary.Busy) and held.request_id == 1

        await consumer.ask(2, Call.SUBMIT, **submit_intent())
        reply = await consumer.received()

        refused_now(reply, 2)
        assert reply.error.message == "the execution EA is busy"
        await fence_output(execution, consumer)
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


@pytest.mark.parametrize(
    ("call", "arguments"),
    [
        (
            Call.CLOSE,
            {
                "symbol": "EURUSD",
                "magic": 7,
                "comment": "c0ffee",
                "position": 8133477,
                "side": 1,
                "volume": 0.01,
                "deviation": 20,
            },
        ),
        (
            Call.BRACKET,
            {
                "symbol": "EURUSD",
                "magic": 7,
                "position": 8133477,
                "slot": 0,
                "generation": 2,
                "sl": 1.08,
                "tp": 0.0,
                "expected_sl": 1.07,
                "expected_tp": 0.0,
                "kind": 1,
                "volume": 0.0,
            },
        ),
        (
            Call.MODIFY,
            {
                "symbol": "EURUSD",
                "magic": 7,
                "ticket": 9001,
                "kind": 3,
                "price": 1.07,
                "trigger": 1.075,
                "expiry": 0,
            },
        ),
        (Call.CANCEL, {"symbol": "EURUSD", "magic": 7, "tickets": (9001, 9002)}),
    ],
    ids=["close", "bracket", "modify", "cancel"],
)
async def test_every_intent_reaches_the_execution_ea_and_its_rows_reach_the_node(call, arguments):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        spawner.ignored = frozenset({ACCOUNT_OPEN, EXECUTION_OPEN})
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "GBPUSD")
        consumer = await Consumer.connect(port)
        rows = [
            command_row(41),
            command_row(0, retcode=mirror.TRADE_RETCODE_POSITION_CLOSED),
            command_row(0, retcode=0, error=4754),
        ]

        await consumer.ask(1, call, **arguments)
        request = await execution.request()
        await execution.send(answer(request.request_id, call, rows))
        reply = await consumer.received()

        assert arguments_of(request)[1] == arguments
        assert calls.read_hub_result(calls.CALLS[call], reply) == rows
        await fence_output(spawner, consumer)
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


# ── No publisher needed, none a delay ─────────────────────────────────────────


async def test_an_order_for_a_symbol_with_no_publisher_reaches_the_execution_ea_at_once():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        spawner.ignored = frozenset({ACCOUNT_OPEN, EXECUTION_OPEN})
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "GBPUSD")
        consumer = await Consumer.connect(port)

        await consumer.ask(1, Call.SUBMIT, **submit_intent("EURUSD"))
        request = await execution.request()
        await execution.send(answer(request.request_id, Call.SUBMIT, SENT))
        reply = await consumer.received()

        assert arguments_of(request) == (Call.SUBMIT, submit_intent("EURUSD"))
        assert (reply.request_id, reply.error) == (1, None)
        assert calls.read_hub_result(calls.CALLS[Call.SUBMIT], reply) == SENT
        await fence_output(spawner, consumer)
        await fence_output(execution, consumer)
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


async def test_an_order_passes_its_symbols_publisher_blocked_in_a_cold_count():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.PUBLISHER, "EURUSD")
        assert isinstance(await eurusd.received(), binary.Wanted)
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        consumer = await Consumer.connect(port)
        await consumer.subscribed(1, Subscription(Stream.TICKS, "EURUSD"))
        assert await eurusd.received() == binary.Wanted("EURUSD", True, ())
        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 180))
        await consumer.ask(2, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        held = await consumer.received()
        assert isinstance(held, binary.Busy) and held.request_id == 2
        assert arguments_of(await eurusd.request())[0] is Call.SYMBOL_INFO_TICK

        await consumer.ask(3, Call.SUBMIT, **submit_intent("EURUSD"))
        request = await execution.request()
        await execution.send(answer(request.request_id, Call.SUBMIT, SENT))
        reply = await consumer.received()

        assert (reply.request_id, reply.error) == (3, None)
        await fence_output(eurusd, consumer)
        await consumer.close()
        await execution.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_nodes_order_is_not_delayed_by_another_node_adding_a_timeframe_on_its_symbol():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.PUBLISHER, "EURUSD")
        assert isinstance(await eurusd.received(), binary.Wanted)
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        node_a = await Consumer.connect(port)
        node_b = await Consumer.connect(port)

        await node_a.subscribed(1, Subscription(Stream.BARS, "EURUSD", Series.H4))
        told = await eurusd.received()
        # The publisher blocks in the new timeframe's first bar read and sends nothing more.
        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 180))
        await node_b.ask(1, Call.SUBMIT, **submit_intent("EURUSD"))
        request = await execution.request()
        await execution.send(answer(request.request_id, Call.SUBMIT, SENT))
        reply = await node_b.received()

        assert told == binary.Wanted("EURUSD", False, (mirror.TIMEFRAME_H4,))
        assert (reply.request_id, reply.error) == (1, None)
        await fence_output(eurusd, node_b)
        await node_a.close()
        await node_b.close()
        await execution.close()
        await eurusd.close()
        await spawner.close()
    server.close()


# ── Order events ──────────────────────────────────────────────────────────────


async def test_the_execution_eas_transactions_of_every_symbol_and_of_none_reach_subscribers():
    hub, server, port = await run_hub()
    execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
    consumer = await Consumer.connect(port)
    await consumer.subscribed(1, Subscription(Stream.TRADE_TRANSACTIONS))
    sent = [
        transaction("GBPUSD"),
        transaction("", TransactionType.REQUEST, request_symbol="XAUUSD"),
        transaction(""),
    ]

    for frame in sent:
        await execution.send(frame)

    assert [await consumer.received() for _ in sent] == sent
    await consumer.close()
    await execution.close()
    server.close()


@pytest.mark.parametrize("chart_role", [ChartRole.PUBLISHER, ChartRole.SPAWNER])
async def test_a_transaction_from_any_ea_but_the_execution_ea_is_refused(chart_role):
    hub, server, port = await run_hub()
    ea = await FakeEa.connect(port, chart_role, "EURUSD")
    ea.ignore(frozenset({ACCOUNT_OPEN, EXECUTION_OPEN, binary.Wanted("EURUSD", False, ())}))
    consumer = await Consumer.connect(port)
    await consumer.subscribed(1, Subscription(Stream.TRADE_TRANSACTIONS))

    await ea.send(transaction("EURUSD"))

    refusal = await ea.received()
    assert refusal == binary.Refusal(f"a TradeTransaction frame from a {chart_role} EA")
    await asyncio.wait_for(ea.ws.wait_closed(), SAFETY_TIMEOUT_S)
    await consumer.subscribed(2, Subscription(Stream.TRADE_TRANSACTIONS))
    await consumer.close()
    server.close()


# ── Outcome recovery ──────────────────────────────────────────────────────────


async def test_outcomes_are_asked_of_the_execution_ea_whatever_the_symbols_publisher():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.PUBLISHER, "EURUSD")
        assert isinstance(await eurusd.received(), binary.Wanted)
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "GBPUSD")
        consumer = await Consumer.connect(port)
        held = transaction("", TransactionType.REQUEST, request_symbol="EURUSD")

        await consumer.ask(3, Call.OUTCOMES, symbol="EURUSD", request_ids=(41, 42))
        request = await execution.request()
        await execution.send(answer(request.request_id, Call.OUTCOMES, [held]))
        reply = await consumer.received()

        assert arguments_of(request) == (
            Call.OUTCOMES,
            {"symbol": "EURUSD", "request_ids": (41, 42)},
        )
        assert calls.read_hub_result(calls.CALLS[Call.OUTCOMES], reply) == [held]
        await fence_output(eurusd, consumer)
        await consumer.close()
        await execution.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_outcomes_asked_while_no_execution_ea_is_connected_are_deferred_and_its_chart_asked():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        spawner.ignored = frozenset({ACCOUNT_OPEN})
        consumer = await Consumer.connect(port)

        await consumer.ask(3, Call.OUTCOMES, symbol="EURUSD", request_ids=(41,))
        reply = await consumer.received()
        requested = await spawner.received()

        assert (reply.error.kind, reply.error.retry_after_ms) == (ErrorKind.NO_PUBLISHER, 1_000)
        assert reply.error.message == "no execution EA is connected; chart requested"
        assert requested == EXECUTION_OPEN
        await consumer.close()
        await spawner.close()
    server.close()
