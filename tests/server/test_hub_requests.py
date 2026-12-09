"""The hub's requests: each routed to the EA of its call's role and symbol, or answered by the hub,
under its deadline and behind the clock gate, with every epoch converted at the hub."""

import asyncio
import calendar
import json
import logging
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import hub_doubles
import pytest
from ea_wire import FakeEa, answer, arguments_of, decode_to_ea, zeroed
from hub_doubles import (
    MAX_AGE_S,
    Consumer,
    Peer,
    controlled_clock,
    eventually,
    health_of,
    run_hub,
    sample,
    settings,
    settle,
    verified,
    verified_by,
)
from mirror_samples import BROKER_EPOCH, CLOCK, UTC_EPOCH
from websockets.frames import CloseCode

from mt5connector.client.config import MT5Config
from mt5connector.client.hub import HubSession
from mt5connector.server import hub_gate, ws_server
from mt5connector.server.hub_resync import Resync
from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.binary import ErrorKind
from mt5connector.server.wire.history_wire import TICK_TIMEFRAME, Series
from mt5connector.server.wire.push_wire import ChartRole, Stream, Subscription, TransactionType

Call = calls.Call
# Mid-July 2025 the broker's clock runs three hours ahead of true UTC.
SUMMER_UTC = calendar.timegm((2025, 7, 15, 10, 0, 0))
SUMMER_BROKER = calendar.timegm((2025, 7, 15, 13, 0, 0))
HOUR = 3_600
# The arguments beside the symbol a history read of each call carries here.
HISTORY_ARGUMENTS = {
    Call.COPY_RATES_RANGE: {
        "timeframe": mirror.TIMEFRAME_M1,
        "date_from": UTC_EPOCH,
        "date_to": UTC_EPOCH + 60,
    },
    Call.COPY_TICKS_RANGE: {"date_from": UTC_EPOCH, "date_to": UTC_EPOCH + 60, "flags": 1},
    Call.RANGES: {},
}


def tick(epoch=BROKER_EPOCH, msc=123, bid=1.085):
    return {
        "time": epoch,
        "bid": bid,
        "ask": bid + 0.00012,
        "last": 0.0,
        "volume": 0,
        "time_msc": epoch * 1000 + msc,
        "flags": 6,
        "volume_real": 0.0,
    }


def rates(epoch):
    return {
        "time": epoch,
        "open": 1.085,
        "high": 1.0852,
        "low": 1.0849,
        "close": 1.0851,
        "tick_volume": 42,
        "spread": 12,
        "real_volume": 0,
    }


async def publisher(port, symbol="EURUSD"):
    """A publisher of the symbol, its first wanted frame read."""
    ea = await FakeEa.connect(port, ChartRole.PUBLISHER, symbol)
    assert isinstance(await ea.received(), binary.Wanted)
    return ea


async def nothing(ws, timeout=0.3):
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(ws.recv(), timeout)


def warnings(caplog):
    return [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]


def deferred(kind: ErrorKind, retry_after_ms=1_000):
    return (kind, retry_after_ms)


def error_of(reply: binary.Answer):
    assert reply.last and reply.count == 0
    return (reply.error.kind, reply.error.retry_after_ms)


# ── The gate and /health ──────────────────────────────────────────────────────


async def test_before_a_verifying_sample_every_request_is_answered_not_ready_and_health_is_503():
    hub, server, port = await run_hub()
    consumer = await Consumer.connect(port)

    await consumer.ask(1, Call.ACCOUNT_INFO)
    await consumer.ask(2, Call.COMMISSION_SCHEDULE, symbol="EURUSD")
    first, second = await consumer.received(), await consumer.received()
    status, body = await health_of(port)

    assert [(first.request_id, error_of(first)), (second.request_id, error_of(second))] == [
        (1, deferred(ErrorKind.NOT_READY)),
        (2, deferred(ErrorKind.NOT_READY)),
    ]
    assert status == 503
    assert body["ok"] is False
    assert body["result"] | {"sample_age_s": None} == {
        "spawner": False,
        "account": False,
        "execution": False,
        "chart_count": None,
        "chart_limit": False,
        "chart_limit_refused_at": None,
        "clock": None,
        "sample_age_s": None,
        "bootstrap_missed": False,
        "in_flight": 0,
        "pending": [],
    }
    await consumer.close()
    server.close()


async def test_after_a_verifying_sample_a_request_reaches_its_ea_and_health_is_200_with_the_load():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        consumer = await Consumer.connect(port)

        await consumer.ask(7, Call.ACCOUNT_INFO)
        request = await account.request()
        status, body = await health_of(port)

        assert arguments_of(request) == (Call.ACCOUNT_INFO, {})
        assert (status, body["ok"]) == (200, True)
        result = body["result"]
        assert (result["spawner"], result["in_flight"], result["bootstrap_missed"]) == (
            True,
            1,
            False,
        )
        assert result["account"] is True
        assert result["pending"] == [{"role": "account", "symbol": "EURUSD", "requests": 1}]
        assert 0 <= result["sample_age_s"] < MAX_AGE_S
        assert result["clock"]["symbol"] == "EURUSD"
        assert abs(result["clock"]["skew_s"]) <= 1
        assert result["clock"]["offset_s"] == CLOCK.offset_at(int(time.time())).total_seconds()
        await consumer.close()
        await account.close()
        await execution.close()
        await spawner.close()
    server.close()


async def test_a_gate_that_shuts_when_the_samples_stop_answers_not_ready_again():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
    await asyncio.sleep(MAX_AGE_S * 1.5)

    await consumer.ask(1, Call.ACCOUNT_INFO)

    assert error_of(await consumer.received()) == deferred(ErrorKind.NOT_READY)
    assert (await health_of(port))[0] == 503
    await spawner.close()
    server.close()


async def test_a_missed_bootstrap_window_leaves_the_hub_serving_with_its_gate_shut(caplog):
    caplog.set_level(logging.CRITICAL, logger="mt5connector.server.hub_gate")
    hub, server, port = await run_hub(clock_bootstrap_seconds=0.05)
    hub.start()
    await asyncio.sleep(0.1)
    consumer = await Consumer.connect(port)

    await consumer.ask(1, Call.ACCOUNT_INFO)
    refused = await consumer.received()
    status, body = await health_of(port)

    assert error_of(refused) == deferred(ErrorKind.NOT_READY)
    assert (status, body["result"]["bootstrap_missed"]) == (503, True)
    assert [record.getMessage() for record in caplog.records] == [
        "broker clock: no fresh server-time sample in 0.05 s"
    ]
    await consumer.close()
    server.close()


async def test_health_answers_get_alone():
    hub, server, port = await run_hub()
    loop = asyncio.get_running_loop()

    def post():
        import urllib.error
        import urllib.request

        request = urllib.request.Request(f"http://127.0.0.1:{port}/health", data=b"", method="POST")
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(request, timeout=1)
        return refused.value.code

    assert await loop.run_in_executor(None, post) == 405
    server.close()


# ── Routing ───────────────────────────────────────────────────────────────────


async def test_the_command_guard_refuses_a_missing_execution_ea_and_requests_its_chart():
    hub, server, port = await run_hub()
    spawner = await FakeEa.connect(port, ChartRole.SPAWNER, "EURUSD")
    async with verified_by(spawner):
        assert await spawner.received() == binary.OpenChart(ChartRole.ACCOUNT, "EURUSD")
        consumer = await Consumer.connect(port)
        await consumer.ask(1, Call.ORDER_SEND, request=calls.trade_request({"symbol": "GUARD"}))
        refused = await consumer.received(timeout=0.2)

        assert refused.error.kind is ErrorKind.NOT_SERVED
        assert refused.error.retry_after_ms is None
        assert refused.error.message == "no execution EA is connected; chart requested"
        assert await spawner.received() == binary.OpenChart(ChartRole.EXECUTION, "EURUSD")

        ea = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        await consumer.ask(2, Call.ORDER_SEND, request=calls.trade_request({"symbol": "GUARD"}))
        request = await ea.request()
        assert arguments_of(request)[0] is Call.ORDER_SEND
        sent = zeroed(
            calls.CALLS[Call.ORDER_SEND].layout,
            retcode=mirror.TRADE_RETCODE_PLACED,
            request_id=41,
        )
        await ea.send(answer(request.request_id, Call.ORDER_SEND, sent))
        reply = await consumer.received()
        assert reply.error is None
        assert calls.read_hub_result(calls.CALLS[Call.ORDER_SEND], reply) == sent
        await ea.close()
        await consumer.close()
        await spawner.close()
    server.close()


async def test_the_command_guard_refuses_an_unverified_clock_while_a_read_still_defers():
    hub, server, port = await run_hub()
    consumer = await Consumer.connect(port)
    await consumer.ask(1, Call.ORDER_SEND, request=calls.trade_request({"symbol": "GUARD"}))
    await consumer.ask(2, Call.SYMBOL_INFO_TICK, symbol="GUARD")
    command, read = await consumer.received(), await consumer.received()

    assert command.error.kind is ErrorKind.NOT_SERVED
    assert command.error.retry_after_ms is None
    assert command.error.message == "the broker clock is not verified"
    assert error_of(read) == deferred(ErrorKind.NOT_READY)
    await consumer.close()
    server.close()


async def test_an_ea_answering_not_served_is_refused_as_a_broken_frame():
    hub, server, port = await run_hub()
    ea = await publisher(port, "GUARD")
    payload = b"\x00" * 8 + b"\x09\x00\x00"
    raw = (
        binary.HEADER.pack(binary.VERSION, binary.FrameKind.ANSWER, 2, 42, 0, len(payload))
        + payload
    )
    await ea.ws.send(raw)

    refusal = await ea.received()

    assert isinstance(refusal, binary.Refusal)
    assert "an EA answering not_served" in refusal.message
    await ea.close()
    server.close()


async def test_a_request_no_ea_serves_is_deferred_at_once_and_its_chart_asked_each_time():
    hub, server, port = await run_hub()
    loop = asyncio.get_running_loop()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)

        started = loop.time()
        await consumer.ask(1, Call.SYMBOL_INFO, symbol="XAUUSD")
        first = await consumer.received()
        answered_in = loop.time() - started
        await consumer.ask(2, Call.SYMBOL_INFO_TICK, symbol="XAUUSD")
        second = await consumer.received()
        opened = [await spawner.received(), await spawner.received()]

        assert answered_in < 0.010
        assert [(first.request_id, error_of(first)), (second.request_id, error_of(second))] == [
            (1, deferred(ErrorKind.NO_PUBLISHER)),
            (2, deferred(ErrorKind.NO_PUBLISHER)),
        ]
        assert opened == [binary.OpenChart(ChartRole.PUBLISHER, "XAUUSD")] * 2
        with pytest.raises(TimeoutError):
            await spawner.received(timeout=0.3)
        await consumer.close()
        await spawner.close()
    server.close()


@pytest.mark.parametrize("call", list(HISTORY_ARGUMENTS), ids=lambda call: call.name.lower())
async def test_a_history_read_with_no_history_ea_asks_the_spawner_for_its_history_chart(call):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)

        await consumer.ask(1, call, symbol="EURUSD", **HISTORY_ARGUMENTS[call])
        refused = await consumer.received()

        assert error_of(refused) == deferred(ErrorKind.NO_PUBLISHER)
        assert await spawner.received() == binary.OpenChart(ChartRole.HISTORY, "EURUSD")
        await consumer.close()
        await spawner.close()
    server.close()


@pytest.mark.parametrize(
    ("role", "call", "arguments"),
    [
        (ChartRole.PUBLISHER, Call.SYMBOL_INFO_TICK, {}),
        (ChartRole.HISTORY, Call.COPY_TICKS_RANGE, HISTORY_ARGUMENTS[Call.COPY_TICKS_RANGE]),
    ],
    ids=["publisher", "history"],
)
async def test_an_unanswered_chart_open_defers_reads_and_is_sent_again_on_the_next_use(
    role, call, arguments
):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        ea = None
        try:
            await consumer.ask(1, call, symbol="EURUSD", **arguments)
            assert error_of(await consumer.received()) == deferred(ErrorKind.NO_PUBLISHER)
            assert await spawner.received() == binary.OpenChart(role, "EURUSD")

            await consumer.ask(2, call, symbol="EURUSD", **arguments)
            reply = await consumer.received()
            assert error_of(reply) == deferred(ErrorKind.NO_PUBLISHER)
            assert reply.last_error == 0
            assert await spawner.received() == binary.OpenChart(role, "EURUSD")

            ea = await FakeEa.connect(port, role, "EURUSD")
            await eventually(lambda: (role, "EURUSD") in hub._served)
            await consumer.ask(3, call, symbol="EURUSD", **arguments)
            request = await ea.request()
            value = tick() if call is Call.SYMBOL_INFO_TICK else [tick()]
            await ea.send(answer(request.request_id, call, value))
            reply = await consumer.received()
            assert reply.request_id == 3
            assert reply.error is None
            assert reply.count == 1
            result = calls.read_hub_result(calls.CALLS[call], reply)
            if call is Call.SYMBOL_INFO_TICK:
                assert result["time"] == UTC_EPOCH
            else:
                assert result["time"].tolist() == [UTC_EPOCH]
        finally:
            if ea is not None:
                await ea.close()
            await consumer.close()
            await spawner.close()
    server.close()
    await server.wait_closed()


async def test_a_request_on_a_chart_that_failed_to_open_carries_the_spawners_error():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        await consumer.ask(1, Call.SYMBOL_INFO, symbol="NOSUCH")
        await consumer.received()
        assert await spawner.received() == binary.OpenChart(ChartRole.PUBLISHER, "NOSUCH")

        await spawner.send(binary.ChartFailed(ChartRole.PUBLISHER, "NOSUCH", 4301))
        await eventually(lambda: (ChartRole.PUBLISHER, "NOSUCH") in hub._failed)
        await consumer.ask(2, Call.SYMBOL_INFO, symbol="NOSUCH")
        await consumer.ask(3, Call.COMMISSION_SCHEDULE, symbol="NOSUCH")
        refused = [await consumer.received(), await consumer.received()]

        assert [
            (reply.request_id, error_of(reply), reply.last_error, reply.error.message)
            for reply in refused
        ] == [
            (
                2,
                (ErrorKind.EA_ERROR, None),
                4301,
                "the publisher chart of NOSUCH failed to open: MQL5 error 4301",
            ),
            (
                3,
                (ErrorKind.EA_ERROR, None),
                4301,
                "the publisher chart of NOSUCH failed to open: MQL5 error 4301",
            ),
        ]
        await consumer.close()
        await spawner.close()
    server.close()


async def test_an_account_read_with_no_spawner_is_deferred_and_asks_for_no_chart():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        await spawner.close()
        await eventually(lambda: hub._spawner is None)

        await consumer.ask(1, Call.POSITIONS_GET)
        refused = await consumer.received()

        assert error_of(refused) == deferred(ErrorKind.NO_PUBLISHER)
        await consumer.close()
    server.close()


async def test_two_requests_an_ea_answers_in_reverse_order_resolve_each_with_its_own_answer():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        await eventually(lambda: hub_doubles.health(port)[1]["result"]["execution"])
        session = HubSession(
            MT5Config(
                account=12345678,
                server="Broker-Demo",
                ws_url=f"ws://127.0.0.1:{port}",
            ),
            asyncio.get_running_loop(),
            lambda frame: None,
            None,
            MagicMock(),
        )
        await session.connect()

        tick_read = asyncio.create_task(session.symbol_info_tick("EURUSD"))
        outcomes_read = asyncio.create_task(session.outcomes("EURUSD", (7,)))
        tick_request = await eurusd.request()
        outcomes_request = await execution.request()
        await execution.send(answer(outcomes_request.request_id, Call.OUTCOMES, []))
        await eurusd.send(answer(tick_request.request_id, Call.SYMBOL_INFO_TICK, tick()))

        outcomes = await asyncio.wait_for(outcomes_read, 1)
        ticked = await asyncio.wait_for(tick_read, 1)
        assert (outcomes.result, outcomes.last_error) == ((), 0)
        assert ticked.result._asdict() == tick(UTC_EPOCH)
        await session.disconnect()
        await execution.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_ea_leaving_answers_each_request_pending_on_it_ea_gone_at_once():
    hub, server, port = await run_hub()
    loop = asyncio.get_running_loop()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)
        await consumer.ask(1, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        await consumer.ask(2, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        await eurusd.request()
        await eurusd.request()

        started = loop.time()
        await eurusd.close()
        gone = [await consumer.received(timeout=0.1), await consumer.received(timeout=0.1)]

        assert loop.time() - started < 0.1
        assert sorted((reply.request_id, error_of(reply)) for reply in gone) == [
            (1, (ErrorKind.EA_GONE, None)),
            (2, (ErrorKind.EA_GONE, None)),
        ]
        await consumer.close()
        await spawner.close()
    server.close()


async def test_a_read_its_ea_never_answers_is_answered_timeout_at_the_read_deadline(
    caplog, monkeypatch
):
    caplog.set_level(logging.WARNING, logger="mt5connector.server.ws_server")
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    hub, server, port = await run_hub()
    loop = asyncio.get_running_loop()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await consumer.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        request = await eurusd.request()
        started = loop.time()
        timed = await consumer.received()
        waited = loop.time() - started
        await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick()))

        assert 0.19 <= waited < 0.3
        assert (timed.request_id, error_of(timed)) == (5, (ErrorKind.TIMEOUT, None))
        await nothing(consumer.ws)
        assert [
            record.levelno for record in caplog.records if "deadline" in record.getMessage()
        ] == [logging.ERROR]
        assert any(f"request {request.request_id}" in warning for warning in warnings(caplog))
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


@pytest.mark.parametrize("call", list(HISTORY_ARGUMENTS), ids=lambda call: call.name.lower())
async def test_a_history_read_its_ea_sends_no_busy_for_is_held_at_the_hub_for_the_history_bound(
    call,
):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)

        asked = time.monotonic()
        await consumer.ask(5, call, symbol="EURUSD", **HISTORY_ARGUMENTS[call])
        await eurusd.request()
        (pending,) = hub._requests.all()

        assert 900 <= pending.deadline - asked < 901
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_busy_holds_a_read_past_its_deadline_and_its_answer_within_the_bound_is_delivered(
    monkeypatch,
):
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await consumer.ask(3, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        request = await eurusd.request()
        await eurusd.send(binary.Busy(request.request_id, 1))
        told = await consumer.received()
        await asyncio.sleep(0.5)
        await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick()))
        answered = await consumer.received()

        assert told == binary.Busy(3, 1)
        assert (answered.request_id, answered.error, answered.last) == (3, None, True)
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_ea_whose_pongs_stop_is_dropped_and_its_requests_answered_ea_gone(monkeypatch):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    hub, peers, tasks, eurusd = await _asked_a_deaf_publisher(settings())
    loop = asyncio.get_running_loop()
    started = loop.time()

    while eurusd.closed is None:
        await asyncio.sleep(0.005)

    # Three intervals without a pong, and the interval before the ping that went unanswered.
    assert loop.time() - started < 0.2
    assert _answers(peers[-1]) == [(9, ErrorKind.EA_GONE)]
    await _end(peers, tasks)


async def test_a_busy_holds_off_the_keepalive_until_its_bound_and_margin_pass(monkeypatch):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, peers, tasks, eurusd = await _asked_a_deaf_publisher(settings())
    loop = asyncio.get_running_loop()
    eurusd.put_ea(binary.Busy(eurusd.asked, 1))
    started = loop.time()

    await asyncio.sleep(0.5)
    kept = eurusd.closed is None
    while eurusd.closed is None:
        await asyncio.sleep(0.005)

    assert kept
    assert 1.2 <= loop.time() - started < 1.5
    assert _answers(peers[-1]) == [(9, ErrorKind.TIMEOUT)]
    await _end(peers, tasks)


async def test_a_history_reads_busy_holds_its_request_and_its_eas_keepalive_for_its_whole_bound(
    monkeypatch,
):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    timeouts = []
    wait = asyncio.wait

    async def timed_wait(aws, *, timeout=None, return_when=asyncio.ALL_COMPLETED):
        timeouts.append(timeout)
        return await wait(aws, timeout=timeout, return_when=return_when)

    monkeypatch.setattr(asyncio, "wait", timed_wait)
    hub, peers, tasks, eurusd = await _asked_a_deaf_publisher(settings())
    told = time.monotonic()
    eurusd.put_ea(binary.Busy(eurusd.asked, calls.HISTORY_BUSY_S))

    await asyncio.sleep(0.5)
    (pending,) = hub._requests.all()
    bound = calls.HISTORY_BUSY_S + calls.BUSY_MARGIN_S

    assert eurusd.closed is None
    assert bound <= pending.deadline - told < bound + 1
    # The keepalive waits for the deaf EA's pong until the busy's bound and margin pass.
    assert bound - 1 < max(timeout for timeout in timeouts if timeout is not None) <= bound
    await _end(peers, tasks)


async def test_an_ea_wide_busy_holds_a_read_pending_on_its_ea_past_its_deadline(monkeypatch):
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await consumer.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        request = await eurusd.request()
        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 1))
        told = await consumer.received()
        assert told == binary.Busy(5, 1)
        await nothing(consumer.ws, timeout=0.5)
        await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick()))
        answered = await consumer.received()

        assert (answered.request_id, answered.error, answered.last) == (5, None, True)
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_read_sent_to_an_ea_under_its_ea_wide_busy_is_held_past_its_deadline(
    caplog, monkeypatch
):
    caplog.set_level(logging.DEBUG, logger="mt5connector.server.ws_server")
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 1))
        await eventually(
            lambda: any("busy for" in record.getMessage() for record in caplog.records)
        )
        await consumer.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        request = await eurusd.request()
        told = await consumer.received()
        assert told == binary.Busy(5, 1)
        await nothing(consumer.ws, timeout=0.5)
        await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick()))
        answered = await consumer.received()

        assert (answered.request_id, answered.error, answered.last) == (5, None, True)
        assert "the publisher EA for EURUSD is busy for up to 1 s" in [
            record.getMessage() for record in caplog.records if record.levelno == logging.DEBUG
        ]
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_eas_next_frame_ends_its_hold_and_a_pending_read_waits_its_deadline_from_then(
    monkeypatch,
):
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, server, port = await run_hub()
    loop = asyncio.get_running_loop()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await consumer.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        await eurusd.request()
        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 1))
        told = await consumer.received()
        assert told == binary.Busy(5, 1)
        await eurusd.send(sample("EURUSD"))
        sent = loop.time()
        timed = await consumer.received()
        waited = loop.time() - sent

        assert (timed.request_id, error_of(timed)) == (5, (ErrorKind.TIMEOUT, None))
        # One read deadline after the frame, well before the hold's bound and margin pass.
        assert 0.15 <= waited < 0.6
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_ea_wide_hold_that_ends_with_nothing_from_its_ea_answers_timeout_and_drops_it(
    monkeypatch,
):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, peers, tasks, eurusd = await _asked_a_deaf_publisher(settings())
    loop = asyncio.get_running_loop()
    eurusd.put_ea(binary.Busy(calls.EA_BUSY_ID, 1))
    started = loop.time()

    await eventually(lambda: eurusd.closed is not None)

    assert 1.2 <= loop.time() - started < 1.5
    assert _answers(peers[-1]) == [(9, ErrorKind.TIMEOUT)]
    await _end(peers, tasks)


async def test_a_spawner_under_an_ea_wide_busy_is_kept_until_its_hold_ends(monkeypatch):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub = ws_server.Hub(CLOCK, settings())
    spawner = Peer()
    tasks = [asyncio.create_task(hub.handler(spawner))]
    spawner.put_ea(binary.EaHello(ChartRole.SPAWNER, "EURUSD"))
    await settle()
    loop = asyncio.get_running_loop()
    spawner.deaf = True
    spawner.put_ea(binary.Busy(calls.EA_BUSY_ID, 1))
    started = loop.time()

    await eventually(lambda: spawner.closed is not None)

    assert 1.2 <= loop.time() - started < 1.5
    await _end([spawner], tasks)


async def test_a_shorter_hold_replacing_a_longer_one_drops_a_hung_ea_at_its_own_end(monkeypatch):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.1)
    hub, peers, tasks, eurusd = await _asked_a_deaf_publisher(settings())
    loop = asyncio.get_running_loop()
    eurusd.put_ea(binary.Busy(calls.EA_BUSY_ID, 2))
    # Past the ping timeout, so the keepalive is waiting on the first hold when it is replaced.
    await asyncio.sleep(0.15)
    eurusd.put_ea(binary.Busy(calls.EA_BUSY_ID, 0))
    started = loop.time()

    await eventually(lambda: eurusd.closed is not None)

    # The replacement's bound and margin, well before the first hold's.
    assert 0.09 <= loop.time() - started < 0.6
    assert _answers(peers[-1]) == [(9, ErrorKind.TIMEOUT)]
    await _end(peers, tasks)


async def test_a_pong_from_an_ea_ends_its_hold_and_a_pending_read_waits_its_deadline_from_then(
    monkeypatch,
):
    monkeypatch.setattr(ws_server, "PING_INTERVAL_S", 0.02)
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    hub, peers, tasks, eurusd = await _asked_a_deaf_publisher(settings())
    loop = asyncio.get_running_loop()
    eurusd.put_ea(binary.Busy(calls.EA_BUSY_ID, 5))
    await settle()
    await eventually(lambda: len(eurusd.pings) > 0)

    eurusd.deaf = False
    eurusd.pong()
    ponged = loop.time()
    await eventually(lambda: _answers(peers[-1]) != [])

    # One read deadline after the pong, long before the hold's bound and margin.
    assert loop.time() - ponged < 1.0
    assert _answers(peers[-1]) == [(9, ErrorKind.TIMEOUT)]
    assert eurusd.closed is None
    await _end(peers, tasks)


async def test_an_ea_wide_busy_holds_every_request_pending_on_its_ea_each_under_its_consumers_id(
    monkeypatch,
):
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.5)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        first = await Consumer.connect(port)
        second = await Consumer.connect(port)

        await first.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        await second.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        await second.ask(7, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        requests = [await eurusd.request() for _ in range(3)]
        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 1))
        assert await first.received() == binary.Busy(5, 1)
        assert {await second.received(), await second.received()} == {
            binary.Busy(5, 1),
            binary.Busy(7, 1),
        }
        await asyncio.gather(nothing(first.ws, timeout=0.5), nothing(second.ws, timeout=0.5))
        for request in requests:
            await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick()))
        answered = [await first.received(), await second.received(), await second.received()]

        assert [(reply.request_id, reply.error) for reply in answered] == [
            (5, None),
            (5, None),
            (7, None),
        ]
        await first.close()
        await second.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_released_read_command_and_history_request_each_wait_their_own_calls_deadline(
    monkeypatch,
):
    monkeypatch.setattr(calls, "COMMAND_DEADLINE_S", 0.1)
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.4)
    monkeypatch.setattr(calls, "HISTORY_BUSY_S", 0.9)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, server, port = await run_hub()
    loop = asyncio.get_running_loop()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        history = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)

        await consumer.ask(1, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        read = await eurusd.request()
        await consumer.ask(2, Call.ORDER_SEND, request=calls.trade_request({"symbol": "EURUSD"}))
        await execution.request()
        await consumer.ask(3, Call.RANGES, symbol="EURUSD")
        await history.request()
        # The read's own earlier busy is no longer kept once its EA's hold ends. It is received
        # before the holds: a busy still unsent would take a later one's end.
        await eurusd.send(binary.Busy(read.request_id, 3))
        told = [await consumer.received()]
        for ea in (eurusd, execution, history):
            await ea.send(binary.Busy(calls.EA_BUSY_ID, 3))
        told += [await consumer.received() for _ in range(3)]
        assert sorted((busy.request_id, busy.bound_s) for busy in told) == [
            (1, 3),
            (1, 3),
            (2, 3),
            (3, 3),
        ]
        for ea in (eurusd, execution, history):
            await ea.send(sample("EURUSD"))
        released = loop.time()
        waited = {}
        for _ in range(3):
            timed = await consumer.received(timeout=2.0)
            assert error_of(timed) == (ErrorKind.TIMEOUT, None)
            waited[timed.request_id] = loop.time() - released

        assert 0.07 <= waited[2] < 0.3
        assert 0.35 <= waited[1] < 0.7
        assert 0.85 <= waited[3] < 1.5
        await consumer.close()
        await history.close()
        await execution.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_another_eas_requests_are_answered_while_one_ea_is_held(monkeypatch):
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        gbpusd = await publisher(port, "GBPUSD")
        consumer = await Consumer.connect(port)

        await consumer.ask(5, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        held = await eurusd.request()
        await eurusd.send(binary.Busy(calls.EA_BUSY_ID, 1))
        assert await consumer.received() == binary.Busy(5, 1)
        await consumer.ask(7, Call.SYMBOL_INFO_TICK, symbol="GBPUSD")
        served = await gbpusd.request()
        await gbpusd.send(answer(served.request_id, Call.SYMBOL_INFO_TICK, tick()))
        other = await consumer.received()
        await eurusd.send(answer(held.request_id, Call.SYMBOL_INFO_TICK, tick()))
        last = await consumer.received()

        assert (other.request_id, other.error) == (7, None)
        assert (last.request_id, last.error) == (5, None)
        await consumer.close()
        await gbpusd.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def _asked_a_deaf_publisher(hub_settings):
    """A hub with a verified clock and a publisher asked one read, after which it answers no ping;
    its peers end with the consumer's."""
    hub = ws_server.Hub(CLOCK, hub_settings)
    spawner = Peer()
    eurusd = Peer()
    consumer = Peer()
    peers = [spawner, eurusd, consumer]
    tasks = [asyncio.create_task(hub.handler(peer)) for peer in peers]
    spawner.put_ea(binary.EaHello(ChartRole.SPAWNER, "EURUSD"))
    eurusd.put_ea(binary.EaHello(ChartRole.PUBLISHER, "EURUSD"))
    consumer.put_frame(binary.AdapterHello())
    for _ in range(8):
        spawner.put_ea(sample("EURUSD"))
        await asyncio.sleep(MAX_AGE_S / 4)
    count, body = calls.encode_arguments(calls.CALLS[Call.SYMBOL_INFO_TICK], {"symbol": "EURUSD"})
    consumer.put_frame(binary.Request(9, Call.SYMBOL_INFO_TICK, count, body))
    await settle()
    (asked,) = [decode_to_ea(raw) for raw in eurusd.sent if raw[1] == binary.FrameKind.REQUEST]
    eurusd.asked = asked.request_id
    eurusd.deaf = True
    return hub, peers, tasks, eurusd


def _answers(consumer: Peer) -> list:
    replies = [binary.decode(raw, binary.Sender.HUB) for raw in consumer.sent]
    return [
        (reply.request_id, reply.error.kind)
        for reply in replies
        if isinstance(reply, binary.Answer)
    ]


async def _end(peers, tasks) -> None:
    for peer in peers:
        await peer.close()
    await asyncio.wait_for(asyncio.gather(*tasks), timeout=2)


async def test_the_consumers_request_past_its_pending_bound_is_answered_overflow_at_once():
    hub, server, port = await run_hub(pending_bound=2)
    async with verified(port) as spawner:
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        consumer = await Consumer.connect(port)

        for request_id in (1, 2, 3):
            await consumer.ask(request_id, Call.ACCOUNT_INFO)
        refused = await consumer.received()

        assert (refused.request_id, error_of(refused)) == (3, (ErrorKind.OVERFLOW, None))
        await consumer.close()
        await account.close()
        await spawner.close()
    server.close()


async def test_a_request_its_eas_queue_has_no_room_for_is_answered_overflow():
    hub = ws_server.Hub(CLOCK, settings(ea_queue_bound=1))
    execution = Peer()
    spawner = Peer(stuck=True)
    account = Peer(stuck=True)
    consumer = Peer()
    tasks = [
        asyncio.create_task(hub.handler(peer)) for peer in (execution, spawner, account, consumer)
    ]
    execution.put_ea(binary.EaHello(ChartRole.EXECUTION, "EURUSD"))
    spawner.put_ea(binary.EaHello(ChartRole.SPAWNER, "EURUSD"))
    account.put_ea(binary.EaHello(ChartRole.ACCOUNT, "EURUSD"))
    consumer.put_frame(binary.AdapterHello())
    for _ in range(8):
        spawner.put_ea(sample("EURUSD"))
        await asyncio.sleep(MAX_AGE_S / 4)

    # The first is taken into the send that never completes, the second fills the queue of one.
    consumer.put_frame(binary.Request(1, Call.ACCOUNT_INFO, 0, b""))
    await settle()
    consumer.put_frame(binary.Request(2, Call.ACCOUNT_INFO, 0, b""))
    consumer.put_frame(binary.Request(3, Call.ACCOUNT_INFO, 0, b""))
    await settle()

    assert _answers(consumer) == [(3, ErrorKind.OVERFLOW)]
    await _end((execution, spawner, account, consumer), tasks)


# ── Answers ───────────────────────────────────────────────────────────────────


async def test_a_bar_window_reaches_the_ea_on_the_brokers_clock_and_its_rows_return_in_true_utc():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)

        await consumer.ask(
            1,
            Call.COPY_RATES_RANGE,
            symbol="EURUSD",
            timeframe=mirror.TIMEFRAME_M1,
            date_from=SUMMER_UTC,
            date_to=SUMMER_UTC + HOUR,
        )
        request = await eurusd.request()
        await eurusd.send(
            answer(request.request_id, Call.COPY_RATES_RANGE, [rates(SUMMER_BROKER + 1_800)])
        )
        reply = await consumer.received()
        bars = calls.read_hub_result(calls.CALLS[Call.COPY_RATES_RANGE], reply)

        assert arguments_of(request) == (
            Call.COPY_RATES_RANGE,
            {
                "symbol": "EURUSD",
                "timeframe": mirror.TIMEFRAME_M1,
                "date_from": SUMMER_BROKER,
                "date_to": SUMMER_BROKER + HOUR,
            },
        )
        assert (reply.request_id, reply.part, reply.last) == (1, 0, True)
        assert bars["time"].tolist() == [SUMMER_UTC + 1_800]
        assert bars["time_close"].tolist() == [SUMMER_UTC + 1_800 + 60]
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_answer_in_parts_reaches_the_consumer_part_by_part_in_true_utc():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)
        await consumer.ask(
            4,
            Call.COPY_TICKS_RANGE,
            symbol="EURUSD",
            date_from=UTC_EPOCH,
            date_to=UTC_EPOCH + 60,
            flags=1,
        )
        request = await eurusd.request()

        await eurusd.send(
            answer(request.request_id, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False)
        )
        first = await consumer.received()
        assert await eurusd.received() == binary.Receipt(request.request_id, 0)
        await eurusd.send(
            answer(request.request_id, Call.COPY_TICKS_RANGE, [tick(msc=2), tick(msc=3)], part=1)
        )
        second = await consumer.received()
        row = calls.CALLS[Call.COPY_TICKS_RANGE]

        assert [(part.part, part.last, part.count) for part in (first, second)] == [
            (0, False, 1),
            (1, True, 2),
        ]
        times = [calls.read_hub_result(row, part)["time_msc"].tolist() for part in (first, second)]
        assert times == [[UTC_EPOCH * 1000 + 1], [UTC_EPOCH * 1000 + 2, UTC_EPOCH * 1000 + 3]]
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_eas_error_reaches_the_consumer_with_the_mql5_error_it_left():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await consumer.ask(2, Call.SYMBOL_INFO, symbol="EURUSD")
        request = await eurusd.request()
        failure = binary.AnswerError(ErrorKind.EA_ERROR, "")
        await eurusd.send(binary.Answer(request.request_id, 0, True, 4301, error=failure))
        reply = await consumer.received()

        assert (reply.request_id, reply.last_error, error_of(reply)) == (
            2,
            4301,
            (ErrorKind.EA_ERROR, None),
        )
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_eas_deferral_reaches_the_consumer_with_the_protocols_retry_delay():
    hub, server, port = await run_hub()
    async with verified(port):
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)
        try:
            await consumer.ask(2, Call.SYMBOL_INFO, symbol="EURUSD")
            request = await eurusd.request()
            failure = binary.AnswerError(
                ErrorKind.SYNCING, "still syncing", int(calls.RETRY_AFTER_S * 1000)
            )
            await eurusd.send(binary.Answer(request.request_id, 0, True, 0, error=failure))
            reply = await consumer.received()

            assert (reply.request_id, error_of(reply)) == (2, (ErrorKind.SYNCING, 1_000))
        finally:
            await consumer.close()
            await eurusd.close()
    server.close()
    await server.wait_closed()


async def test_an_ea_answering_a_kind_the_hub_alone_answers_is_refused_and_its_requests_gone():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await consumer.ask(2, Call.SYMBOL_INFO, symbol="EURUSD")
        request = await eurusd.request()
        failure = binary.AnswerError(ErrorKind.NOT_READY, "", 5_000)
        await eurusd.send(binary.Answer(request.request_id, 0, True, 0, error=failure))
        reply = await consumer.received()
        refusal = await eurusd.received()

        assert (reply.request_id, error_of(reply)) == (2, (ErrorKind.EA_GONE, None))
        assert isinstance(refusal, binary.Refusal)
        await asyncio.wait_for(eurusd.ws.wait_closed(), 1)
        assert eurusd.ws.close_code == 1002
        await consumer.close()
        await spawner.close()
    server.close()


async def test_a_tick_read_reaches_the_history_ea_on_its_broker_window_with_no_fact_after_it():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)

        await consumer.ask(
            1,
            Call.COPY_TICKS_RANGE,
            symbol="EURUSD",
            date_from=UTC_EPOCH,
            date_to=UTC_EPOCH + 60,
            flags=1,
        )
        request = await eurusd.request()
        await eurusd.send(answer(request.request_id, Call.COPY_TICKS_RANGE, [tick()]))
        reply = await consumer.received()
        ticks = calls.read_hub_result(calls.CALLS[Call.COPY_TICKS_RANGE], reply)

        assert arguments_of(request) == (
            Call.COPY_TICKS_RANGE,
            {
                "symbol": "EURUSD",
                "date_from": BROKER_EPOCH,
                "date_to": BROKER_EPOCH + 60,
                "flags": 1,
            },
        )
        assert (reply.request_id, reply.error, reply.last) == (1, None, True)
        assert ticks["time_msc"].tolist() == [UTC_EPOCH * 1000 + 123]
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def ranges_read(consumer, ea, request_id: int, floors: list[tuple[int, int]]):
    """A ranges read the history EA answers with a MaxBars of 100,000 and the floors, each a
    timeframe and its broker second: the request the EA received, and the ranges the consumer
    received."""
    await consumer.ask(request_id, Call.RANGES, symbol="EURUSD")
    request = await ea.request()
    await ea.send(answer(request.request_id, Call.RANGES, (100_000, floors, BROKER_EPOCH + 30)))
    reply = await consumer.received()
    return request, calls.read_hub_result(calls.CALLS[Call.RANGES], reply)


def floors_of(ranges: calls.Ranges) -> dict[Series, tuple[int, int]]:
    return {series: (entry.floor, entry.generation) for series, entry in ranges.series.items()}


@pytest.fixture
def ranges_store(tmp_path):
    (tmp_path / "broker" / "ticks" / "EURUSD").mkdir(parents=True)
    metadata = tmp_path / ".mt5-connector"
    metadata.mkdir()
    (metadata / "resync.json").write_text(
        json.dumps(
            {
                "EURUSD": {
                    "months": {},
                    "outcome": "downloaded",
                    "month": "",
                    "reason": "",
                }
            }
        )
    )
    return tmp_path


def assert_ranges_facts(ranges):
    assert ranges.first_tick == UTC_EPOCH + 30
    # The fixture has no tick files, so no store has appeared yet.
    assert ranges.claimable_through == 0
    assert ranges.resync_failure == ""


@pytest.mark.parametrize("has_file", [False, True], ids=["empty-directory", "first-file"])
def test_a_claimable_store_edge_appears_with_its_first_tick_file(ranges_store, has_file):
    if has_file:
        (ranges_store / "broker/ticks/EURUSD/202507.tkc").write_bytes(b"tick history")
    resync = Resync(
        CLOCK,
        settings(history_store=ranges_store),
        ready=lambda: False,
        release=lambda symbol: True,
        closed_at=lambda symbol: 0,
        monotonic=lambda: 0,
        request=lambda call, arguments: False,
    )
    edge = resync.claimable_through("EURUSD", UTC_EPOCH + 30, int(time.time()))
    if has_file:
        assert edge == 1_752_537_600
    else:
        assert edge == 0


def test_the_ranges_answer_names_the_records_latest_failure(ranges_store):
    path = ranges_store / ".mt5-connector" / "resync.json"
    path.write_text(
        json.dumps(
            {
                "EURUSD": {
                    "months": {},
                    "outcome": "failed",
                    "month": "202507",
                    "reason": "the measurement did not restore the month",
                }
            }
        )
    )
    resync = Resync(
        CLOCK,
        settings(history_store=ranges_store),
        ready=lambda: False,
        release=lambda symbol: True,
        closed_at=lambda symbol: 0,
        monotonic=lambda: 0,
        request=lambda call, arguments: False,
    )
    assert resync.failure("EURUSD") == "202507: the measurement did not restore the month"


async def test_a_ranges_answer_is_stored_and_reaches_the_consumer_in_true_utc_by_generation(
    ranges_store,
):
    hub, server, port = await run_hub(history_store=ranges_store)
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)
        h1 = (mirror.TIMEFRAME_H1, BROKER_EPOCH)
        ticks = (TICK_TIMEFRAME, BROKER_EPOCH + 30)
        before = int(time.time())

        request, first = await ranges_read(
            consumer, eurusd, 1, [h1, (mirror.TIMEFRAME_M1, BROKER_EPOCH + HOUR), ticks]
        )
        _, again = await ranges_read(
            consumer, eurusd, 2, [h1, (mirror.TIMEFRAME_M1, BROKER_EPOCH + HOUR), ticks]
        )
        _, moved = await ranges_read(
            consumer, eurusd, 3, [h1, (mirror.TIMEFRAME_M1, BROKER_EPOCH + 2 * HOUR), ticks]
        )

        assert arguments_of(request) == (Call.RANGES, {"symbol": "EURUSD"})
        assert first.maxbars == 100_000
        assert list(first.series) == [Series.M1, Series.H1, Series.TICKS]
        assert floors_of(first) == {
            Series.M1: (UTC_EPOCH + HOUR, 1),
            Series.H1: (UTC_EPOCH, 1),
            Series.TICKS: (UTC_EPOCH + 30, 1),
        }
        assert all(
            before - 1 <= entry.measured_at <= int(time.time()) for entry in first.series.values()
        )
        assert floors_of(again) == floors_of(first)
        assert floors_of(moved) == {
            Series.M1: (UTC_EPOCH + 2 * HOUR, 2),
            Series.H1: (UTC_EPOCH, 1),
            Series.TICKS: (UTC_EPOCH + 30, 1),
        }
        for ranges in (first, again, moved):
            assert_ranges_facts(ranges)
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_ranges_answer_omitting_a_series_the_last_one_carried_no_longer_advertises_it(
    ranges_store,
):
    hub, server, port = await run_hub(history_store=ranges_store)
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)
        h1 = (mirror.TIMEFRAME_H1, BROKER_EPOCH)
        ticks = (TICK_TIMEFRAME, BROKER_EPOCH + 30)

        await ranges_read(consumer, eurusd, 1, [h1, (mirror.TIMEFRAME_M1, BROKER_EPOCH), ticks])
        _, emptied = await ranges_read(consumer, eurusd, 2, [h1, ticks])

        assert floors_of(emptied) == {
            Series.H1: (UTC_EPOCH, 1),
            Series.TICKS: (UTC_EPOCH + 30, 1),
        }
        assert_ranges_facts(emptied)
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_series_back_in_a_ranges_answer_after_one_omitted_it_steps_its_generation(
    ranges_store,
):
    hub, server, port = await run_hub(history_store=ranges_store)
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)
        h1 = (mirror.TIMEFRAME_H1, BROKER_EPOCH)
        m1 = (mirror.TIMEFRAME_M1, BROKER_EPOCH)

        await ranges_read(consumer, eurusd, 1, [h1, m1])
        await ranges_read(consumer, eurusd, 2, [h1])
        _, back = await ranges_read(consumer, eurusd, 3, [h1, m1])

        assert floors_of(back) == {Series.M1: (UTC_EPOCH, 2), Series.H1: (UTC_EPOCH, 1)}
        assert_ranges_facts(back)
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


@pytest.mark.parametrize("call", [Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE])
async def test_a_window_starting_past_the_clocks_range_after_it_ends_is_refused_invalid(call):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        window = {"symbol": "EURUSD", "date_from": 10**12, "date_to": UTC_EPOCH}
        if call is Call.COPY_RATES_RANGE:
            await consumer.ask(1, call, timeframe=mirror.TIMEFRAME_M1, **window)
        else:
            await consumer.ask(1, call, flags=1, **window)
        reply = await consumer.received()

        assert (reply.request_id, error_of(reply)) == (1, (ErrorKind.INVALID_WINDOW, None))
        assert reply.error.message == "the window starts after it ends"
        await consumer.close()
        await spawner.close()
    server.close()


SCHEDULE = {
    "ret": 0,
    "last_error": 0,
    "rules": [
        {
            "currency": "USD",
            "mode_range": "SYMBOL_COMMISSION_RANGE_VOLUME",
            "mode_charge": "SYMBOL_COMMISSION_CHARGE_INSTANT",
            "mode_entry": "SYMBOL_COMMISSION_ENTRY_INOUT",
            "mode_direction": "SYMBOL_COMMISSION_DIRECTION_BOTH",
            "mode_profit": "SYMBOL_COMMISSION_PROFIT_ALL",
            "tiers": [
                {
                    "mode": "SYMBOL_COMMISSION_MONEY_DEPOSIT",
                    "volume_type": "SYMBOL_COMMISSION_VOLUME_TYPE_VOLUME",
                    "value": 3.5,
                    "min_value": 0.0,
                    "max_value": 0.0,
                    "range_from": 0.0,
                    "range_to": 0.0,
                    "currency": "USD",
                }
            ],
        }
    ],
}
WEEK = [[[64_800, 0]]] + [[[0, 61_140], [64_800, 0]]] * 4 + [[[0, 61_020]], []]
SESSIONS = {"quote": WEEK, "trade": WEEK, "last_error": 0}


async def test_a_commission_schedule_is_answered_from_the_publishers_latest_relay():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        row = calls.CALLS[Call.COMMISSION_SCHEDULE]

        await consumer.ask(1, Call.COMMISSION_SCHEDULE, symbol="EURUSD")
        unpublished = await consumer.received()
        opened = await spawner.received()
        eurusd = await publisher(port)
        await consumer.ask(2, Call.COMMISSION_SCHEDULE, symbol="EURUSD")
        unrelayed = await consumer.received()
        await eurusd.send(binary.Commissions("EURUSD", SCHEDULE))
        await settle()
        await consumer.ask(3, Call.COMMISSION_SCHEDULE, symbol="EURUSD")
        schedule = await consumer.received()
        await eurusd.send(binary.Commissions("GBPUSD", SCHEDULE))
        await settle()
        await consumer.ask(4, Call.COMMISSION_SCHEDULE, symbol="EURUSD")
        refused = await consumer.received()

        assert error_of(unpublished) == deferred(ErrorKind.NO_PUBLISHER)
        assert opened == binary.OpenChart(ChartRole.PUBLISHER, "EURUSD")
        assert error_of(unrelayed) == deferred(ErrorKind.SYNCING)
        assert (schedule.error, calls.read_hub_result(row, schedule)) == (None, SCHEDULE)
        assert error_of(refused) == (ErrorKind.EA_ERROR, None)
        assert refused.error.message == (
            "the commission_schedule relay for EURUSD was refused: "
            "symbol 'GBPUSD' is not the relay's 'EURUSD'"
        )
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_trading_sessions_are_answered_from_the_publishers_latest_relay():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await eurusd.send(binary.Sessions("EURUSD", SESSIONS))
        await settle()
        await consumer.ask(1, Call.TRADING_SESSIONS, symbol="EURUSD")
        reply = await consumer.received()

        assert calls.read_hub_result(calls.CALLS[Call.TRADING_SESSIONS], reply) == SESSIONS
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


def _with_day(week, index, day):
    return week[:index] + [day] + week[index + 1 :]


@pytest.mark.parametrize(
    ("relayed", "reason"),
    [
        (
            binary.Sessions("GBPUSD", SESSIONS),
            "symbol 'GBPUSD' is not the relay's 'EURUSD'",
        ),
        (
            binary.Sessions(
                "EURUSD", SESSIONS | {"quote": _with_day(WEEK, 1, [[0, 61_140], [-1, 0]])}
            ),
            "quote[1][1] holds a negative second: [-1, 0]",
        ),
        (
            binary.Sessions(
                "EURUSD", SESSIONS | {"trade": _with_day(WEEK, 2, [[61_140, 0], [64_800, 3_600]])}
            ),
            "trade[2][1] does not end after it starts: [64800, 3600]",
        ),
        (
            binary.Sessions("EURUSD", SESSIONS | {"trade": _with_day(WEEK, 2, [[3_600, 3_600]])}),
            "trade[2][0] does not end after it starts: [3600, 3600]",
        ),
    ],
    ids=["another-symbol", "negative-from", "from-after-to", "from-at-to"],
)
async def test_refused_trading_sessions_answer_the_read_with_the_refusal_until_a_frame_is_accepted(
    relayed, reason
):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await eurusd.send(relayed)
        await settle()
        await consumer.ask(1, Call.TRADING_SESSIONS, symbol="EURUSD")
        refused = await consumer.received()
        await eurusd.send(binary.Sessions("EURUSD", SESSIONS))
        await settle()
        await consumer.ask(2, Call.TRADING_SESSIONS, symbol="EURUSD")
        accepted = await consumer.received()

        assert error_of(refused) == (ErrorKind.EA_ERROR, None)
        assert refused.error.message == (
            f"the trading_sessions relay for EURUSD was refused: {reason}"
        )
        assert calls.read_hub_result(calls.CALLS[Call.TRADING_SESSIONS], accepted) == SESSIONS
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_session_ending_at_0_is_kept_whatever_its_start():
    quote = _with_day(WEEK, 0, [[0, 0], [86_399, 0]])
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)

        await eurusd.send(binary.Sessions("EURUSD", SESSIONS | {"quote": quote}))
        await settle()
        await consumer.ask(1, Call.TRADING_SESSIONS, symbol="EURUSD")
        reply = await consumer.received()

        assert calls.read_hub_result(calls.CALLS[Call.TRADING_SESSIONS], reply)["quote"] == quote
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_an_order_reaches_the_execution_ea_with_its_expiration_on_the_brokers_clock():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "GBPUSD")
        consumer = await Consumer.connect(port)
        order = calls.trade_request(
            {"action": 5, "symbol": "EURUSD", "volume": 0.1, "price": 1.08, "type": 2}
            | {"type_time": 2, "expiration": UTC_EPOCH, "magic": 77, "comment": "nt-1"}
        )

        await consumer.ask(6, Call.ORDER_SEND, request=order)
        request = await execution.request()
        sent = zeroed(binary.TRADE_RESULT, retcode=mirror.TRADE_RETCODE_PLACED, request_id=11)
        await execution.send(answer(request.request_id, Call.ORDER_SEND, sent))
        reply = await consumer.received()

        assert arguments_of(request) == (
            Call.ORDER_SEND,
            {"request": order | {"expiration": BROKER_EPOCH}},
        )
        assert calls.read_hub_result(calls.CALLS[Call.ORDER_SEND], reply) == sent
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


def order_timing_lines(caplog) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith(("order timing:", "transaction from:"))
    ]


async def test_with_order_timing_off_no_order_is_timed_or_logged(caplog):
    caplog.set_level(logging.INFO, logger=ws_server.__name__)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "GBPUSD")
        consumer = await Consumer.connect(port)
        await consumer.subscribed(10, Subscription(Stream.TRADE_TRANSACTIONS))

        await consumer.ask(1, Call.ORDER_SEND, request=calls.trade_request({"comment": "one"}))
        request = await execution.request()
        held = dict(hub._order_timings)
        sent = zeroed(binary.TRADE_RESULT, retcode=mirror.TRADE_RETCODE_PLACED, request_id=11)
        await execution.send(answer(request.request_id, Call.ORDER_SEND, sent))
        await consumer.received()
        await execution.send(
            binary.TradeTransaction(
                zeroed(binary.TRADE_TRANSACTION, type=TransactionType.REQUEST),
                zeroed(binary.TRADE_REQUEST, comment="one"),
                zeroed(binary.TRADE_RESULT, request_id=11),
            )
        )
        await consumer.received()

        assert held == {}
        assert hub._order_timings == {}
        assert order_timing_lines(caplog) == []
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


async def test_with_order_timing_on_each_order_is_logged_and_dropped_as_it_ends(caplog):
    caplog.set_level(logging.INFO, logger=ws_server.__name__)
    hub, server, port = await run_hub(order_timing=True)
    async with verified(port) as spawner:
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "GBPUSD")
        consumer = await Consumer.connect(port)
        sent = zeroed(binary.TRADE_RESULT, retcode=mirror.TRADE_RETCODE_PLACED, request_id=11)

        await consumer.ask(1, Call.ORDER_SEND, request=calls.trade_request({"comment": "one"}))
        await consumer.ask(2, Call.ORDER_SEND, request=calls.trade_request({"comment": "two"}))
        first, second = await execution.request(), await execution.request()
        both = set(hub._order_timings)
        await execution.send(answer(first.request_id, Call.ORDER_SEND, sent))
        await consumer.received()
        after_first = set(hub._order_timings)
        lines_after_first = order_timing_lines(caplog)
        await execution.send(answer(second.request_id, Call.ORDER_SEND, sent))
        await consumer.received()

        assert both == {first.request_id, second.request_id}
        assert after_first == {second.request_id}
        assert len(lines_after_first) == 1
        assert f"hub_id={first.request_id} " in lines_after_first[0]
        assert "comment=one " in lines_after_first[0]
        assert hub._order_timings == {}
        lines = order_timing_lines(caplog)
        assert len(lines) == 2
        assert "comment=two " in lines[1]
        assert "H_WRITE=None" not in lines[1] and "H_ANSWER=None" not in lines[1]
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


async def test_outcomes_reach_the_consumer_as_the_transactions_held_with_epochs_in_true_utc():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        consumer = await Consumer.connect(port)
        held = binary.TradeTransaction(
            zeroed(
                binary.TRADE_TRANSACTION,
                type=TransactionType.REQUEST,
                time_type=mirror.ORDER_TIME_SPECIFIED,
                time_expiration=BROKER_EPOCH,
            ),
            zeroed(
                binary.TRADE_REQUEST,
                symbol="EURUSD",
                type_time=mirror.ORDER_TIME_SPECIFIED,
                expiration=BROKER_EPOCH,
            ),
            zeroed(
                binary.TRADE_RESULT,
                retcode=mirror.TRADE_RETCODE_INVALID_EXPIRATION,
                request_id=11,
                comment="Invalid expiration",
            ),
        )

        await consumer.ask(6, Call.OUTCOMES, symbol="EURUSD", request_ids=(11, 12))
        request = await execution.request()
        await execution.send(answer(request.request_id, Call.OUTCOMES, [held]))
        reply = await consumer.received()

        assert arguments_of(request) == (
            Call.OUTCOMES,
            {"symbol": "EURUSD", "request_ids": (11, 12)},
        )
        assert calls.read_hub_result(calls.CALLS[Call.OUTCOMES], reply) == [
            binary.TradeTransaction(
                held.transaction | {"time_expiration": UTC_EPOCH},
                held.request | {"expiration": UTC_EPOCH},
                held.result,
            )
        ]
        await consumer.close()
        await execution.close()
        await spawner.close()
    server.close()


@pytest.mark.parametrize(
    ("request_frame", "message"),
    [
        (binary.Request(1, 99, 0, b""), "request 1: unknown call 99"),
        (binary.Request(1, Call.SYMBOL_INFO, 0, b""), "symbol_info: missing argument: symbol"),
    ],
    ids=["unknown-call", "missing-argument"],
)
async def test_a_request_the_hub_cannot_read_is_refused_and_closes_the_consumer(
    request_frame, message
):
    hub, server, port = await run_hub()
    consumer = await Consumer.connect(port)

    await consumer.send(request_frame)

    assert await consumer.received() == binary.Refusal(message)
    await asyncio.wait_for(consumer.ws.wait_closed(), 1)
    assert consumer.ws.close_code == 1002
    server.close()


async def test_a_bar_read_of_a_timeframe_no_series_serves_is_refused():
    hub, server, port = await run_hub()
    consumer = await Consumer.connect(port)

    await consumer.ask(
        1,
        Call.COPY_RATES_RANGE,
        symbol="EURUSD",
        timeframe=mirror.TIMEFRAME_MN1,
        date_from=UTC_EPOCH,
        date_to=UTC_EPOCH + 3_600,
    )

    assert await consumer.received() == binary.Refusal(
        f"timeframe {mirror.TIMEFRAME_MN1} has no history series"
    )
    server.close()


async def test_an_answer_to_a_request_whose_consumer_left_is_dropped_without_a_warning(caplog):
    caplog.set_level(logging.WARNING, logger="mt5connector.server.ws_server")
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)
        await consumer.ask(1, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        request = await eurusd.request()
        await consumer.close()
        await eventually(lambda: not hub._consumers)

        await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick()))
        await settle()

        assert warnings(caplog) == []
        await eurusd.close()
        await spawner.close()
    server.close()


async def test_a_last_part_the_hub_cannot_convert_still_ends_its_request_with_ea_gone():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        eurusd = await publisher(port)
        consumer = await Consumer.connect(port)
        await consumer.ask(8, Call.SYMBOL_INFO_TICK, symbol="EURUSD")
        request = await eurusd.request()

        # A well-formed tick whose time no calendar holds fails its conversion to true UTC.
        await eurusd.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, tick(2**50)))
        reply = await consumer.received()

        assert (reply.request_id, error_of(reply)) == (8, (ErrorKind.EA_GONE, None))
        await consumer.close()
        await spawner.close()
    server.close()


async def test_while_the_gate_is_shut_a_request_at_the_pending_bound_is_answered_not_ready():
    hub, server, port = await run_hub(pending_bound=1)
    async with verified(port) as spawner:
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        consumer = await Consumer.connect(port)
        await consumer.ask(1, Call.ACCOUNT_INFO)
        await account.request()
    await asyncio.sleep(MAX_AGE_S * 1.5)

    await consumer.ask(2, Call.ACCOUNT_INFO)

    assert error_of(await consumer.received()) == deferred(ErrorKind.NOT_READY)
    await consumer.close()
    await account.close()
    await spawner.close()
    server.close()


# New York's 01:00–02:00 on 2025-11-02 happens twice; the broker's clock shows 08:00–09:00 twice.
AUTUMN = calendar.timegm((2025, 11, 2, 0, 0, 0))
# The broker's clock skips 09:00–10:00 on 2026-03-08, though the terminal stamps records in it.
SPRING = calendar.timegm((2026, 3, 8, 0, 0, 0))


async def _window_read(port, call, date_from, date_to, rows):
    """The arguments a range read of true-UTC [date_from, date_to] reaches the EA of its call's role
    with, and the rows its answer carrying `rows` reaches the consumer with."""
    async with verified(port) as spawner:
        eurusd = await FakeEa.connect(port, calls.CALLS[call].role, "EURUSD")
        consumer = await Consumer.connect(port)
        if call is Call.COPY_RATES_RANGE:
            await consumer.ask(
                1,
                call,
                symbol="EURUSD",
                timeframe=mirror.TIMEFRAME_M1,
                date_from=date_from,
                date_to=date_to,
            )
        else:
            await consumer.ask(
                1, call, symbol="EURUSD", date_from=date_from, date_to=date_to, flags=1
            )
        request = await eurusd.request()
        await eurusd.send(answer(request.request_id, call, rows))
        reply = await consumer.received()
        await consumer.close()
        await eurusd.close()
        await spawner.close()
    return arguments_of(request)[1], calls.read_hub_result(calls.CALLS[call], reply)


async def test_a_window_about_the_repeated_hour_is_read_across_every_broker_stamp_reading_into_it():
    hub, server, port = await run_hub()
    # 05:45–06:15Z holds broker 08:45–08:59:59 at the hour's first pass and 08:00–08:15 at its
    # second.
    start = AUTUMN + 5 * HOUR + 45 * 60
    broker_hour = AUTUMN + 8 * HOUR
    stamps = [broker_hour - 10 * 60, broker_hour + 10 * 60, broker_hour + 50 * 60]
    stamps.append(broker_hour + HOUR + 10 * 60)

    arguments, bars = await _window_read(
        port, Call.COPY_RATES_RANGE, start, start + 30 * 60, [rates(stamp) for stamp in stamps]
    )

    assert arguments["date_from"] <= broker_hour
    assert arguments["date_to"] >= broker_hour + HOUR - 1
    # Broker 08:10 and 08:50 read into the window, each at its first occurrence's true UTC.
    assert bars["time"].tolist() == [AUTUMN + 5 * HOUR + 10 * 60, AUTUMN + 5 * HOUR + 50 * 60]
    server.close()


async def test_a_window_about_the_skipped_hour_holds_the_records_stamped_in_it():
    hub, server, port = await run_hub()
    # 07:00–07:10Z holds broker 09:00–09:10, the skipped hour read at the offset before the change,
    # and broker 10:00–10:10.
    start = SPRING + 7 * HOUR
    stamps = [SPRING + 9 * HOUR + 5 * 60, SPRING + 9 * HOUR + 30 * 60, SPRING + 10 * HOUR + 5 * 60]

    arguments, ticks = await _window_read(
        port, Call.COPY_TICKS_RANGE, start, start + 10 * 60, [tick(stamp) for stamp in stamps]
    )

    assert arguments["date_from"] <= SPRING + 9 * HOUR
    assert arguments["date_to"] >= SPRING + 10 * HOUR + 10 * 60
    assert ticks["time"].tolist() == [start + 5 * 60, start + 5 * 60]
    server.close()


@pytest.fixture
def terminal_at(monkeypatch):
    """Sets the true-UTC instant the hub's clock and the spawner's samples read."""

    def at(utc_epoch: int) -> None:
        wall = SimpleNamespace(time=lambda: float(utc_epoch), monotonic=time.monotonic)
        monkeypatch.setattr(hub_gate, "time", wall)
        monkeypatch.setattr(hub_doubles, "time", wall)

    return at


def _iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat(timespec="seconds")


# On 2026-03-08 at 07:30Z the terminal reads broker 10:30; a window about the change is read from
# the broker bounds of the offset before it, so its broker start is not after the terminal's time.
@pytest.mark.parametrize("call", [Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE])
@pytest.mark.parametrize(
    ("terminal", "date_from", "date_to", "message"),
    [
        (
            SPRING + 7 * HOUR + 30 * 60,
            SPRING + 8 * HOUR,
            SPRING + 8 * HOUR + 60,
            f"the window starts at {_iso(SPRING + 8 * HOUR)}, after the terminal's time "
            f"{_iso(SPRING + 7 * HOUR + 30 * 60)}",
        ),
        (
            SPRING + 9 * HOUR + 30 * 60,
            SPRING + 8 * HOUR + 60,
            SPRING + 8 * HOUR,
            "the window starts after it ends",
        ),
    ],
    ids=["future", "reversed"],
)
async def test_a_window_invalid_in_true_utc_about_a_clock_change_is_refused_by_the_hub(
    terminal_at, call, terminal, date_from, date_to, message
):
    terminal_at(terminal)
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        ea = await FakeEa.connect(port, calls.CALLS[call].role, "EURUSD")
        consumer = await Consumer.connect(port)
        if call is Call.COPY_RATES_RANGE:
            await consumer.ask(
                1,
                call,
                symbol="EURUSD",
                timeframe=mirror.TIMEFRAME_M1,
                date_from=date_from,
                date_to=date_to,
            )
        else:
            await consumer.ask(
                1, call, symbol="EURUSD", date_from=date_from, date_to=date_to, flags=1
            )
        reply = await consumer.received()

        assert (reply.request_id, error_of(reply)) == (1, (ErrorKind.INVALID_WINDOW, None))
        assert reply.error.message == message
        with pytest.raises(asyncio.TimeoutError):
            await ea.request(timeout=0.3)
        await consumer.close()
        await ea.close()
        await spawner.close()
    server.close()


async def test_a_window_before_the_terminals_time_on_a_constant_offset_day_reaches_its_ea(
    terminal_at,
):
    # On 2026-03-10 the broker's clock runs three hours ahead of true UTC all day.
    day = SPRING + 2 * 86_400
    terminal_at(day + 7 * HOUR + 30 * 60)
    hub, server, port = await run_hub()

    arguments, _ = await _window_read(
        port, Call.COPY_TICKS_RANGE, day + 7 * HOUR, day + 7 * HOUR + 60, []
    )

    assert (arguments["date_from"], arguments["date_to"]) == (
        day + 10 * HOUR,
        day + 10 * HOUR + 60,
    )
    server.close()


@pytest.mark.parametrize("call", [Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE])
async def test_a_range_reads_zero_bound_reaches_the_ea_as_zero(call):
    hub, server, port = await run_hub()

    arguments, _ = await _window_read(port, call, 0, 86_400, [])

    # 1970-01-02 00:00Z read on the broker's EST-based clock of that winter is broker 02:00.
    assert arguments["date_from"] == 0
    assert arguments["date_to"] >= 86_400 + 2 * HOUR
    server.close()


# ── Pacing ────────────────────────────────────────────────────────────────────

TICKS_READ = {"symbol": "EURUSD", "date_from": UTC_EPOCH, "date_to": UTC_EPOCH + 60, "flags": 1}


async def _paced(hub_settings, *, held=False, consumers=1):
    """A hub with a verified clock, its spawner, a history, account and execution EA, a publisher
    and `consumers` consumers, the first one's sends held until released when `held`; its peers
    end with the consumers'."""
    hub = ws_server.Hub(CLOCK, hub_settings)
    eas = {
        ChartRole.SPAWNER: Peer(),
        ChartRole.HISTORY: Peer(),
        ChartRole.ACCOUNT: Peer(),
        ChartRole.EXECUTION: Peer(),
        ChartRole.PUBLISHER: Peer(),
    }
    nodes = [Peer(held=held)] + [Peer() for _ in range(consumers - 1)]
    peers = [*eas.values(), *nodes]
    tasks = [asyncio.create_task(hub.handler(peer)) for peer in peers]
    for chart_role, ea in eas.items():
        ea.put_ea(binary.EaHello(chart_role, "EURUSD"))
    for node in nodes:
        node.put_frame(binary.AdapterHello())
    for _ in range(8):
        eas[ChartRole.SPAWNER].put_ea(sample("EURUSD"))
        await asyncio.sleep(MAX_AGE_S / 4)
    return hub, peers, tasks, eas, nodes


def _ask(node: Peer, request_id: int, call: Call, **arguments) -> None:
    count, body = calls.encode_arguments(calls.CALLS[call], arguments)
    node.put_frame(binary.Request(request_id, call, count, body))


def _to_ea(ea: Peer) -> list:
    return [decode_to_ea(raw) for raw in ea.sent]


def _asked(ea: Peer) -> list[int]:
    return [frame.request_id for frame in _to_ea(ea) if isinstance(frame, binary.Request)]


def _credits(ea: Peer) -> list:
    return [frame for frame in _to_ea(ea) if isinstance(frame, binary.Receipt | binary.Cancel)]


def _replies(node: Peer) -> list:
    return [
        frame
        for frame in (binary.decode(raw, binary.Sender.HUB) for raw in node.sent)
        if isinstance(frame, binary.Answer | binary.Busy)
    ]


def _parts(node: Peer, request_id: int) -> list[tuple[int, bool, object]]:
    return [
        (reply.part, reply.last, None if reply.error is None else reply.error.kind)
        for reply in _replies(node)
        if isinstance(reply, binary.Answer) and reply.request_id == request_id
    ]


def _record(call: Call, n: int):
    """The `n`th record of an answer to the call."""
    row = calls.CALLS[call]
    if row.shape is calls.Shape.TICKS:
        return tick(msc=n)
    elif row.shape is calls.Shape.RATES:
        return rates(BROKER_EPOCH + 60 * n)
    elif row.shape is calls.Shape.TRANSACTIONS:
        return binary.TradeTransaction(
            zeroed(binary.TRADE_TRANSACTION, type=TransactionType.REQUEST),
            zeroed(binary.TRADE_REQUEST, symbol="EURUSD"),
            zeroed(binary.TRADE_RESULT, request_id=n),
        )
    else:
        return zeroed(row.layout, ticket=n)


def _required(call: Call) -> dict:
    """The call's required arguments and its window: the symbol EURUSD, every epoch the shared
    one."""
    values = {}
    for argument in calls.CALLS[call].arguments:
        if argument.name == "symbol" or (
            argument.required and argument.type is calls.ArgType.STRING
        ):
            values[argument.name] = "EURUSD"
        elif argument.type is calls.ArgType.EPOCH:
            values[argument.name] = UTC_EPOCH
        elif argument.name == "timeframe":
            values[argument.name] = mirror.TIMEFRAME_M1
        elif argument.required and argument.type is calls.ArgType.INTEGER:
            values[argument.name] = 1
        elif argument.required and argument.type is calls.ArgType.REQUEST_IDS:
            values[argument.name] = (1, 2)
    return values


@pytest.mark.parametrize("first", ["write", "receipt"])
async def test_a_part_is_credited_once_its_write_and_its_receipt_both_hold_in_either_order(first):
    hub, peers, tasks, eas, (node,) = await _paced(settings(), held=True)
    history = eas[ChartRole.HISTORY]
    _ask(node, 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (asked,) = _asked(history)

    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    for _ in range(5):
        await settle()
    # The node's writer holds part 0: neither event alone releases part 1.
    assert _credits(history) == []
    if first == "write":
        node.release()
        await settle()
        assert _credits(history) == []
        node.put_frame(binary.Receipt(4, 0))
    else:
        node.put_frame(binary.Receipt(4, 0))
        await settle()
        assert _credits(history) == []
        node.release()
    await settle()

    assert _credits(history) == [binary.Receipt(asked, 0)]
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=2)], part=1))
    await settle()
    assert _parts(node, 4) == [(0, False, None), (1, True, None)]
    await _end(peers, tasks)


async def test_an_ea_sending_a_part_before_the_one_ahead_is_confirmed_is_refused():
    hub, peers, tasks, eas, (node,) = await _paced(settings())
    history = eas[ChartRole.HISTORY]
    _ask(node, 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (asked,) = _asked(history)

    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=2)], part=1))
    await settle()

    assert history.closed[0] == CloseCode.PROTOCOL_ERROR
    # Part 1 never reaches the node: the read fails after the part it holds.
    assert _parts(node, 4) == [(0, False, None), (1, True, ErrorKind.EA_GONE)]
    await _end(peers, tasks)


async def _delivered(history: Peer, node: Peer, asked: int, parts: list[list]) -> None:
    """Sends the parts as the EA does, each after the hub's credit for the one before, the node
    confirming each part as it arrives."""
    for k, rows in enumerate(parts):
        last = k == len(parts) - 1
        history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, rows, part=k, last=last))
        await settle()
        assert _parts(node, 4)[-1] == (k, last, None)
        node.put_frame(binary.Receipt(4, k))
        await settle()
        if not last:
            assert _credits(history)[-1] == binary.Receipt(asked, k)
    assert len(_credits(history)) == len(parts) - 1


def _joined_ticks(node: Peer) -> list[int]:
    row = calls.CALLS[Call.COPY_TICKS_RANGE]
    answers = [reply for reply in _replies(node) if isinstance(reply, binary.Answer)]
    return calls.joined(row, [calls.read_hub_result(row, part) for part in answers])[
        "time_msc"
    ].tolist()


async def test_a_fifty_part_answer_through_a_queue_of_two_arrives_whole_once_without_overflow():
    hub, peers, tasks, eas, (node,) = await _paced(settings(consumer_queue_bound=2))
    history = eas[ChartRole.HISTORY]
    _ask(node, 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (asked,) = _asked(history)
    parts = [[tick(msc=2 * k + 1), tick(msc=2 * k + 2)] for k in range(50)]

    await _delivered(history, node, asked, parts)

    assert node.closed is None
    assert [last for _, last, _ in _parts(node, 4)] == [False] * 49 + [True]
    assert _joined_ticks(node) == [UTC_EPOCH * 1000 + n for n in range(1, 101)]
    await _end(peers, tasks)


@pytest.mark.parametrize(
    "sizes",
    [[0], [1], [calls.PART_BYTES // binary.TICK.size], [calls.PART_BYTES // binary.TICK.size, 1]],
    ids=["empty", "one-part", "exact-part", "boundary-then-one"],
)
async def test_an_answer_of_any_size_arrives_whole_one_confirmed_part_at_a_time(sizes):
    hub, peers, tasks, eas, (node,) = await _paced(settings(consumer_queue_bound=2))
    history = eas[ChartRole.HISTORY]
    _ask(node, 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (asked,) = _asked(history)
    parts = []
    n = 0
    for size in sizes:
        parts.append([tick(msc=(n + i) % 60_000) for i in range(size)])
        n += size

    await _delivered(history, node, asked, parts)

    assert node.closed is None
    assert _joined_ticks(node) == [UTC_EPOCH * 1000 + i % 60_000 for i in range(n)]
    await _end(peers, tasks)


async def test_with_a_history_answer_paused_other_reads_orders_and_events_are_served():
    hub, peers, tasks, eas, (node_a, node_b) = await _paced(settings(), consumers=2)
    history, account = eas[ChartRole.HISTORY], eas[ChartRole.ACCOUNT]
    execution = eas[ChartRole.EXECUTION]
    node_b.put_frame(binary.Subscribe(1, Subscription(Stream.TRADE_TRANSACTIONS)))
    _ask(node_a, 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (paused,) = _asked(history)
    history.put_ea(answer(paused, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()
    # Node A never confirms part 0: its read stays paused throughout.

    _ask(node_b, 5, Call.COPY_TICKS_RANGE, **TICKS_READ)
    _ask(node_b, 6, Call.ACCOUNT_INFO)
    _ask(node_b, 7, Call.ORDER_SEND, request=calls.trade_request({"symbol": "EURUSD"}))
    _ask(node_b, 8, Call.OUTCOMES, symbol="EURUSD", request_ids=(1, 2))
    await settle()
    _, same_symbol = _asked(history)
    (account_read,) = _asked(account)
    order, outcomes = _asked(execution)
    history.put_ea(answer(same_symbol, Call.COPY_TICKS_RANGE, [tick(msc=9)]))
    account.put_ea(
        answer(account_read, Call.ACCOUNT_INFO, zeroed(calls.CALLS[Call.ACCOUNT_INFO].layout))
    )
    execution.put_ea(answer(order, Call.ORDER_SEND, zeroed(binary.TRADE_RESULT, request_id=3)))
    execution.put_ea(_record(Call.OUTCOMES, 3))
    execution.put_ea(answer(outcomes, Call.OUTCOMES, [_record(Call.OUTCOMES, 1)], last=False))
    await settle()
    node_b.put_frame(binary.Receipt(8, 0))
    await settle()
    execution.put_ea(answer(outcomes, Call.OUTCOMES, [_record(Call.OUTCOMES, 2)], part=1))
    await settle()

    assert [_parts(node_b, request_id) for request_id in (5, 6, 7, 8)] == [
        [(0, True, None)],
        [(0, True, None)],
        [(0, True, None)],
        [(0, False, None), (1, True, None)],
    ]
    events = [binary.decode(raw, binary.Sender.HUB) for raw in node_b.sent]
    assert any(isinstance(event, binary.TradeTransaction) for event in events)
    assert _credits(history) == []
    assert _parts(node_a, 4) == [(0, False, None)]
    await _end(peers, tasks)


async def test_with_a_deals_answer_paused_on_the_account_ea_another_account_read_is_served():
    hub, peers, tasks, eas, (node_a, node_b) = await _paced(settings(), consumers=2)
    account = eas[ChartRole.ACCOUNT]
    _ask(node_a, 4, Call.HISTORY_DEALS_GET, **_required(Call.HISTORY_DEALS_GET))
    await settle()
    (deals,) = _asked(account)
    account.put_ea(
        answer(deals, Call.HISTORY_DEALS_GET, [_record(Call.HISTORY_DEALS_GET, 1)], last=False)
    )
    await settle()

    _ask(node_b, 5, Call.ACCOUNT_INFO)
    await settle()
    _, read = _asked(account)
    account.put_ea(answer(read, Call.ACCOUNT_INFO, zeroed(calls.CALLS[Call.ACCOUNT_INFO].layout)))
    await settle()

    assert _parts(node_b, 5) == [(0, True, None)]
    assert _parts(node_a, 4) == [(0, False, None)]
    assert _credits(account) == []
    await _end(peers, tasks)


async def test_a_read_paused_ten_minutes_stays_open_unbusied_and_a_silent_producer_fails_its_bound(
    monkeypatch,
):
    hub, peers, tasks, eas, (node,) = await _paced(settings())
    account = eas[ChartRole.ACCOUNT]
    clock = controlled_clock(monkeypatch)
    _ask(node, 4, Call.POSITIONS_GET)
    await settle()
    (asked,) = _asked(account)
    account.put_ea(answer(asked, Call.POSITIONS_GET, [_record(Call.POSITIONS_GET, 1)], last=False))
    await settle()

    # Ten minutes paused, across the EA's busy for other work and its end.
    await clock.advance(300)
    account.put_ea(binary.Busy(calls.EA_BUSY_ID, 0))
    await clock.advance(5)
    account.put_ea(sample("EURUSD"))
    await clock.advance(295)
    # Part 0 alone: no busy for the pause, no timeout, both connections open.
    assert len(_replies(node)) == 1
    assert _parts(node, 4) == [(0, False, None)]
    assert (account.closed, node.closed) == (None, None)

    node.put_frame(binary.Receipt(4, 0))
    await settle()
    assert _credits(account) == [binary.Receipt(asked, 0)]
    # The producer, silent after the credit, fails at one read deadline on and not before.
    await clock.advance(calls.READ_DEADLINE_S - 0.001)
    assert _parts(node, 4) == [(0, False, None)]
    await clock.advance(0.002)
    assert _parts(node, 4) == [(0, False, None), (1, True, ErrorKind.TIMEOUT)]
    monkeypatch.undo()
    await _end(peers, tasks)


async def test_a_credit_given_during_its_eas_hold_holds_the_read_to_the_holds_end(monkeypatch):
    monkeypatch.setattr(calls, "READ_DEADLINE_S", 0.2)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.2)
    hub, peers, tasks, eas, (node,) = await _paced(settings())
    account = eas[ChartRole.ACCOUNT]
    _ask(node, 4, Call.POSITIONS_GET)
    await settle()
    (asked,) = _asked(account)
    account.put_ea(answer(asked, Call.POSITIONS_GET, [_record(Call.POSITIONS_GET, 1)], last=False))
    await settle()
    account.put_ea(binary.Busy(calls.EA_BUSY_ID, 1))
    await settle()

    node.put_frame(binary.Receipt(4, 0))
    await asyncio.sleep(0.6)

    # Told the hold's bound, and not timed out at the read deadline.
    assert _replies(node)[1:] == [binary.Busy(4, 1)]
    account.put_ea(answer(asked, Call.POSITIONS_GET, [_record(Call.POSITIONS_GET, 2)], part=1))
    await settle()
    assert _parts(node, 4) == [(0, False, None), (1, True, None)]
    await _end(peers, tasks)


async def _paused_history_read(hub_settings, *, held=False, consumers=1):
    hub, peers, tasks, eas, nodes = await _paced(hub_settings, held=held, consumers=consumers)
    history = eas[ChartRole.HISTORY]
    _ask(nodes[0], 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (asked,) = _asked(history)
    return hub, peers, tasks, eas, nodes, history, asked


async def test_a_read_cancelled_before_any_part_is_cancelled_at_its_ea_and_its_late_part_dropped(
    caplog,
):
    caplog.set_level(logging.WARNING, logger="mt5connector.server.ws_server")
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())

    node.put_frame(binary.Cancel(4))
    await settle()
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    _ask(node, 5, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    _, other = _asked(history)
    history.put_ea(answer(other, Call.COPY_TICKS_RANGE, [tick(msc=2)]))
    await settle()

    assert _credits(history) == [binary.Cancel(asked)]
    assert _parts(node, 4) == []
    assert _parts(node, 5) == [(0, True, None)]
    assert warnings(caplog) == []
    await _end(peers, tasks)


async def test_a_read_cancelled_after_a_nonfinal_part_gets_no_credit_for_it():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    node.put_frame(binary.Cancel(4))
    node.put_frame(binary.Receipt(4, 0))
    await settle()

    assert _credits(history) == [binary.Cancel(asked)]
    assert _parts(node, 4) == [(0, False, None)]
    assert node.closed is None
    await _end(peers, tasks)


async def test_a_read_cancelled_mid_write_finishes_that_write_and_gets_no_credit():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(
        settings(), held=True
    )
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    node.put_frame(binary.Cancel(4))
    await settle()
    node.release()
    node.put_frame(binary.Receipt(4, 0))
    await settle()

    assert _parts(node, 4) == [(0, False, None)]
    assert _credits(history) == [binary.Cancel(asked)]
    await _end(peers, tasks)


async def test_a_cancel_withdraws_a_credit_still_queued_behind_its_eas_writer():
    hub, peers, tasks, eas, (node,) = await _paced(settings())
    history = eas[ChartRole.HISTORY]
    # The EA's writer holds the read's request; whatever is queued to the EA after it waits.
    history.hold()
    _ask(node, 4, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    (asked,) = _asked(history)
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()
    node.put_frame(binary.Receipt(4, 0))
    await settle()

    node.put_frame(binary.Cancel(4))
    await settle()
    history.release()
    await settle()

    assert _credits(history) == [binary.Cancel(asked)]
    assert _parts(node, 4) == [(0, False, None)]
    await _end(peers, tasks)


def _cancelled(hub_id: int) -> binary.Answer:
    """An EA's answer to the hub's cancel of a read."""
    return binary.Answer(
        hub_id, 0, True, 0, error=binary.AnswerError(ErrorKind.CANCELLED, "the read is cancelled")
    )


async def test_a_parked_read_its_ea_answers_cancelled_ends_at_the_hub_and_tells_its_node_nothing():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()
    node.put_frame(binary.Cancel(4))
    await settle()

    history.put_ea(_cancelled(asked))
    await settle()

    assert _credits(history) == [binary.Cancel(asked)]
    assert _parts(node, 4) == [(0, False, None)]
    assert history.closed is None
    # The hub holds the read no more: a second answer to its cancel is a frame it cannot handle.
    history.put_ea(_cancelled(asked))
    await settle()
    assert history.closed == (CloseCode.PROTOCOL_ERROR, "")
    await _end(peers, tasks)


async def test_a_cancelled_answer_to_a_read_never_cancelled_is_refused():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())

    history.put_ea(_cancelled(asked))
    await settle()

    assert history.closed == (CloseCode.PROTOCOL_ERROR, "")
    assert _parts(node, 4) == [(0, True, ErrorKind.EA_GONE)]
    await _end(peers, tasks)


async def test_a_part_crossing_a_cancel_leaves_the_read_held_until_its_ea_answers_cancelled():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    node.put_frame(binary.Cancel(4))
    await settle()

    # Part 0 was on its way when the cancel reached the EA, which then answers the cancel.
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    history.put_ea(_cancelled(asked))
    await settle()

    assert history.closed is None
    assert _parts(node, 4) == []
    assert _credits(history) == [binary.Cancel(asked)]
    # The answer to the cancel, not the crossing part, ended the read.
    history.put_ea(_cancelled(asked))
    await settle()
    assert history.closed == (CloseCode.PROTOCOL_ERROR, "")
    await _end(peers, tasks)


async def test_reads_cancelled_one_after_another_leave_nothing_held_at_the_hub():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        history = await FakeEa.connect(port, ChartRole.HISTORY, "EURUSD")
        consumer = await Consumer.connect(port)
        asked = []
        for request_id in (1, 2, 3):
            await consumer.ask(request_id, Call.COPY_TICKS_RANGE, **TICKS_READ)
            request = await history.request()
            await history.send(
                answer(
                    request.request_id, Call.COPY_TICKS_RANGE, [tick(msc=request_id)], last=False
                )
            )
            assert (await consumer.received()).request_id == request_id
            await consumer.send(binary.Cancel(request_id))
            assert await history.received() == binary.Cancel(request.request_id)
            await history.send(_cancelled(request.request_id))
            asked.append(request.request_id)

        status, body = await health_of(port)
        assert (body["result"]["in_flight"], body["result"]["pending"]) == (0, [])
        await nothing(consumer.ws)
        # None of them is held: an answer to the first one's cancel is refused.
        await history.send(_cancelled(asked[0]))
        assert isinstance(await history.received(), binary.Refusal)
        await consumer.close()
        await spawner.close()
    server.close()


async def test_a_cancelled_reads_unsent_part_is_never_written():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(
        settings(), held=True
    )
    _ask(node, 5, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    _, ahead = _asked(history)
    # Read 5's answer takes the node's writer; read 4's part waits behind it.
    history.put_ea(answer(ahead, Call.COPY_TICKS_RANGE, [tick(msc=2)]))
    await settle()
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    node.put_frame(binary.Cancel(4))
    await settle()
    node.release()
    await settle()

    assert _parts(node, 4) == []
    assert _parts(node, 5) == [(0, True, None)]
    assert _credits(history) == [binary.Cancel(asked)]
    await _end(peers, tasks)


async def test_a_cancel_racing_the_final_receipt_settles_the_read_once_and_tells_no_ea():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)]))
    await settle()

    node.put_frame(binary.Cancel(4))
    node.put_frame(binary.Receipt(4, 0))
    await settle()

    assert _parts(node, 4) == [(0, True, None)]
    assert _credits(history) == []
    assert node.closed is None
    await _end(peers, tasks)


async def test_a_node_leaving_with_a_paused_read_cancels_it_at_its_ea():
    hub, peers, tasks, eas, (node, other), history, asked = await _paused_history_read(
        settings(), consumers=2
    )
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    await node.close()
    await settle()
    _ask(other, 5, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    _, served = _asked(history)
    history.put_ea(answer(served, Call.COPY_TICKS_RANGE, [tick(msc=2)]))
    await settle()

    assert _credits(history) == [binary.Cancel(asked)]
    assert _parts(other, 5) == [(0, True, None)]
    await _end(peers, tasks)


async def test_an_ea_leaving_fails_a_paused_read_but_still_delivers_a_last_part_it_sent():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(
        settings(), held=True
    )
    _ask(node, 5, Call.COPY_TICKS_RANGE, **TICKS_READ)
    await settle()
    _, finished = _asked(history)
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    history.put_ea(answer(finished, Call.COPY_TICKS_RANGE, [tick(msc=2)]))
    await settle()

    await history.close()
    await settle()
    node.release()
    await settle()
    node.put_frame(binary.Receipt(4, 0))
    node.put_frame(binary.Receipt(5, 0))
    await settle()

    assert _parts(node, 4) == [(0, False, None), (1, True, ErrorKind.EA_GONE)]
    assert _parts(node, 5) == [(0, True, None)]
    assert node.closed is None
    await _end(peers, tasks)


async def test_a_repeated_receipt_grants_one_credit_and_a_stale_one_none():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    node.put_frame(binary.Receipt(4, 0))
    node.put_frame(binary.Receipt(4, 0))
    node.put_frame(binary.Receipt(99, 0))
    await settle()

    assert _credits(history) == [binary.Receipt(asked, 0)]
    assert node.closed is None
    await _end(peers, tasks)


async def test_a_receipt_of_a_part_not_yet_passed_on_is_refused():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    node.put_frame(binary.Receipt(4, 1))
    await settle()

    assert node.closed[0] == CloseCode.PROTOCOL_ERROR
    assert _credits(history)[-1] == binary.Cancel(asked)
    assert binary.Receipt(asked, 0) not in _credits(history)
    await _end(peers, tasks)


async def test_a_receipt_from_a_node_that_did_not_ask_grants_no_credit():
    hub, peers, tasks, eas, (node, other), history, asked = await _paused_history_read(
        settings(), consumers=2
    )
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    other.put_frame(binary.Receipt(4, 0))
    await settle()

    assert _credits(history) == []
    node.put_frame(binary.Receipt(4, 0))
    await settle()
    assert _credits(history) == [binary.Receipt(asked, 0)]
    await _end(peers, tasks)


async def test_an_ea_sending_a_receipt_is_refused():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())

    history.put(binary.encode(binary.Receipt(asked, 0)))
    await settle()

    assert history.closed[0] == CloseCode.PROTOCOL_ERROR
    assert _parts(node, 4) == [(0, True, ErrorKind.EA_GONE)]
    await _end(peers, tasks)


async def test_an_ea_leaving_after_a_parts_write_settles_the_read_once():
    hub, peers, tasks, eas, (node,), history, asked = await _paused_history_read(settings())
    history.put_ea(answer(asked, Call.COPY_TICKS_RANGE, [tick(msc=1)], last=False))
    await settle()

    await history.close()
    await settle()
    node.put_frame(binary.Receipt(4, 0))
    await settle()

    assert _parts(node, 4) == [(0, False, None), (1, True, ErrorKind.EA_GONE)]
    assert _credits(history) == []
    await _end(peers, tasks)


async def _paced_rows(call: Call, arguments: dict, parts: list[list]):
    """The rows a read of the call reaches its node with, its EA answering `parts`, each after the
    credit for the one before, its node confirming each."""
    hub, peers, tasks, eas, (node,) = await _paced(settings())
    ea = eas[calls.CALLS[call].role]
    _ask(node, 4, call, **arguments)
    await settle()
    (asked,) = _asked(ea)
    for k, rows in enumerate(parts):
        last = k == len(parts) - 1
        ea.put_ea(answer(asked, call, rows, part=k, last=last))
        await settle()
        node.put_frame(binary.Receipt(4, k))
        await settle()
    assert len(_credits(ea)) == len(parts) - 1
    row = calls.CALLS[call]
    answers = [reply for reply in _replies(node) if isinstance(reply, binary.Answer)]
    assert [(reply.part, reply.last) for reply in answers] == [
        (k, k == len(parts) - 1) for k in range(len(parts))
    ]
    await _end(peers, tasks)
    return calls.joined(row, [calls.read_hub_result(row, reply) for reply in answers])


@pytest.mark.parametrize("empty_first", [False, True], ids=["split", "empty-converted-part"])
async def test_a_paced_bar_read_across_the_repeated_hour_joins_to_the_true_utc_rows(empty_first):
    # 05:45–06:15Z holds broker 08:45–08:59:59 at the hour's first pass and 08:00–08:15 at its
    # second: broker 08:10 and 08:50 read into it, each at its first occurrence's true UTC.
    start = AUTUMN + 5 * HOUR + 45 * 60
    broker_hour = AUTUMN + 8 * HOUR
    before, early, late, after = (
        broker_hour - 10 * 60,
        broker_hour + 10 * 60,
        broker_hour + 50 * 60,
        broker_hour + HOUR + 10 * 60,
    )
    if empty_first:
        parts = [[rates(before)], [rates(early), rates(late), rates(after)]]
    else:
        parts = [[rates(before), rates(early)], [rates(late), rates(after)]]
    arguments = {
        "symbol": "EURUSD",
        "timeframe": mirror.TIMEFRAME_M1,
        "date_from": start,
        "date_to": start + 30 * 60,
    }

    bars = await _paced_rows(Call.COPY_RATES_RANGE, arguments, parts)

    assert bars["time"].tolist() == [AUTUMN + 5 * HOUR + 10 * 60, AUTUMN + 5 * HOUR + 50 * 60]


async def test_a_paced_tick_read_across_the_skipped_hour_joins_to_the_true_utc_rows():
    # 07:00–07:10Z holds broker 09:00–09:10, the skipped hour read at the offset before the change,
    # and broker 10:00–10:10.
    start = SPRING + 7 * HOUR
    parts = [[tick(SPRING + 9 * HOUR + 5 * 60)], [tick(SPRING + 9 * HOUR + 30 * 60)]]
    parts.append([tick(SPRING + 10 * HOUR + 5 * 60)])
    arguments = {"symbol": "EURUSD", "date_from": start, "date_to": start + 10 * 60, "flags": 1}

    ticks = await _paced_rows(Call.COPY_TICKS_RANGE, arguments, parts)

    assert ticks["time"].tolist() == [start + 5 * 60, start + 5 * 60]


async def test_the_largest_bar_part_reaches_its_node_whole_in_true_utc():
    count = calls.PART_BYTES // binary.RATES.size
    arguments = {
        "symbol": "EURUSD",
        "timeframe": mirror.TIMEFRAME_M1,
        "date_from": SUMMER_UTC,
        "date_to": SUMMER_UTC + 60 * count,
    }
    parts = [[rates(SUMMER_BROKER + 60 * n) for n in range(count)], [rates(SUMMER_BROKER)]]

    bars = await _paced_rows(Call.COPY_RATES_RANGE, arguments, parts)

    # Broker 13:00 is 10:00Z mid-July; each bar closes a minute after it opens.
    expected = [SUMMER_UTC + 60 * n for n in range(count)] + [SUMMER_UTC]
    assert bars["time"].tolist() == expected
    assert bars["time_close"].tolist() == [opened + 60 for opened in expected]


@pytest.mark.parametrize(
    ("call", "arguments"),
    [
        (Call.POSITIONS_GET, {}),
        (Call.POSITIONS_GET, {"symbol": "EURUSD"}),
        (Call.HISTORY_DEALS_GET, None),
        (Call.HISTORY_ORDERS_GET, None),
        (Call.HISTORY_DEALS_RECOVER, None),
        (Call.OUTCOMES, None),
        (Call.COPY_RATES_RANGE, None),
    ],
    ids=[
        "account-positions",
        "publisher-positions",
        "deal-history",
        "order-history",
        "recovered-deals",
        "outcomes",
        "bars",
    ],
)
async def test_every_multipart_answer_is_paced_one_confirmed_part_at_a_time(call, arguments):
    if arguments is None:
        arguments = _required(call)
    hub, peers, tasks, eas, (node,) = await _paced(settings())
    _ask(node, 4, call, **arguments)
    await settle()
    (ea,) = [peer for peer in eas.values() if _asked(peer)]
    (asked,) = _asked(ea)

    ea.put_ea(answer(asked, call, [_record(call, 1)], last=False))
    await settle()
    assert _credits(ea) == []
    node.put_frame(binary.Receipt(4, 0))
    await settle()
    assert _credits(ea) == [binary.Receipt(asked, 0)]
    ea.put_ea(answer(asked, call, [_record(call, 2)], part=1))
    await settle()

    assert [(part, last) for part, last, _ in _parts(node, 4)] == [(0, False), (1, True)]
    await _end(peers, tasks)
