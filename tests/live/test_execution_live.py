"""Execution intents and venue verdicts under publisher load."""

import asyncio
import os
import time
import uuid
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit

import pytest
from certification import (
    SAFETY_TIMEOUT_S,
    ProbeCommand,
    health,
    publisher_ready,
    until,
    with_chart_service,
)
from test_hub_certification import symbols_for
from test_hub_live import MAGIC, refused_order, verdict_of
from test_spawner_live import never_charted
from test_spawner_live import scenario as scenario

from functional.categories import Category
from functional.evidence import save_logs
from functional.execution_burst import Burst, executable_symbols, judge
from functional.runtime import Runtime
from functional.settings import Redactor, load
from mt5connector.client.config import MT5Config
from mt5connector.client.connection import MT5Connection
from mt5connector.client.errors import EaError, NoPublisher, NotReady, NotServed
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.history_wire import Series
from mt5connector.wire.push_wire import (
    BracketKind,
    CommandKind,
    CommandSide,
    CommandSlot,
    Stream,
    Subscription,
)


def burst_for(control, url, *, nodes, symbols, rounds):
    values = load(Path(os.environ["MT5_FUNCTIONAL_ENV_FILE"]))
    return Burst(
        Runtime(Redactor(values)),
        control.container,
        urlsplit(url).port,
        values,
        nodes=nodes,
        symbols=symbols,
        rounds=rounds,
    )


@pytest.mark.category(Category.EXECUTION)
async def test_execution_burst_five_nodes_ten_symbols_three_rounds(spawner_terminal):
    url, control = spawner_terminal
    burst = burst_for(control, url, nodes=5, symbols=10, rounds=3)
    await burst.connect()
    try:
        await with_chart_service(url, burst.run())
        assert judge(burst)
    finally:
        try:
            await burst.flatten()
        finally:
            await burst.disconnect()


@pytest.mark.category(Category.EXECUTION)
async def test_execution_market_submit_while_another_node_adds_a_timeframe(spawner_terminal):
    url, control = spawner_terminal
    burst = burst_for(control, url, nodes=2, symbols=1, rounds=1)
    await burst.connect()
    try:
        await with_chart_service(url, burst.prepare())
        symbol = burst.symbols[0]
        entry = burst.entry(1, 1, 0)
        await asyncio.gather(
            burst.nodes[0].session.subscribe(Subscription(Stream.BARS, symbol, Series.M15)),
            burst.entered(entry, burst.entry_intent(entry)),
        )
        await burst.flatten()
        assert burst.verdicts_matched()
    finally:
        try:
            await burst.flatten()
        finally:
            await burst.disconnect()


@pytest.mark.category(Category.TERMINAL_DISRUPTIONS)
async def test_execution_refuses_after_its_keepalive_expires_then_recovers(scenario):
    session, _, control, url = scenario
    symbol = (await symbols_for(session, 1, control))[0]
    info = next(
        row
        for row in (await session.deferring(calls.Call.SYMBOLS_GET)).result
        if row.name == symbol
    )
    since = time.time()
    try:
        await control.command(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
        await until(
            lambda: health(url),
            lambda result: not result[1]["result"]["execution"],
            SAFETY_TIMEOUT_S,
            "the execution EA's expired keepalive",
        )
        with pytest.raises(NotServed):
            await session.submit(**refused_order(info, info.point))
    finally:
        await control.resume_terminal()
    await until(
        lambda: health(url),
        lambda result: result[1]["ok"],
        SAFETY_TIMEOUT_S,
        "the recovered execution EA and clock",
    )
    log = await control.logs(since)
    assert "its pong is overdue" in log, log
    assert (await session.deferring(calls.Call.ACCOUNT_INFO)).result.trade_allowed


@pytest.mark.category(Category.EXECUTION)
async def test_execution_submit_is_served_during_a_publishers_cold_count(scenario):
    session, owner, control, url = scenario
    symbol = await never_charted(session, control)
    info = next(
        row
        for row in (await session.deferring(calls.Call.SYMBOLS_GET)).result
        if row.name == symbol
    )
    reading = None
    try:
        await session.subscribe(Subscription(Stream.TICKS, symbol))
        reading = asyncio.create_task(session.deferring(calls.Call.SYMBOL_INFO_TICK, symbol=symbol))
        await with_chart_service(
            url,
            owner.first(
                lambda frame: isinstance(frame, binary.Busy) and frame.bound_s > 60,
                SAFETY_TIMEOUT_S,
            ),
        )
        intent = {**refused_order(info, info.point), "comment": f"cold-{time.monotonic_ns():x}"}
        answered = await session.submit(**intent)
        assert len(answered.result) == 1 and answered.result[0].result["retcode"] > 0
    finally:
        if reading is not None:
            reading.cancel()
            await asyncio.gather(reading, return_exceptions=True)
        await session.unsubscribe(Subscription(Stream.TICKS, symbol))


@pytest.mark.category(Category.TERMINAL_DISRUPTIONS)
async def test_execution_refuses_while_the_broker_clock_is_unverified(scenario):
    session, _, control, url = scenario
    symbol = (await symbols_for(session, 1, control))[0]
    info = next(
        row
        for row in (await session.deferring(calls.Call.SYMBOLS_GET)).result
        if row.name == symbol
    )
    try:
        await control.cut_network()
        await until(
            lambda: health(url),
            lambda result: result[1]["result"]["clock"] is None,
            SAFETY_TIMEOUT_S,
            "the unverified broker clock",
        )
        with pytest.raises(NotServed):
            await session.submit(**refused_order(info, info.point))
        with pytest.raises(NotReady) as deferred:
            await session.request(calls.Call.ACCOUNT_INFO)
        assert deferred.value.retry_after_s == 1
    finally:
        await control.restore_network()
    values = load(Path(os.environ["MT5_FUNCTIONAL_ENV_FILE"]))
    connection = MT5Connection(
        MT5Config(
            account=int(values["MT5_LOGIN"]),
            server=values["MT5_SERVER"],
            ws_url=url,
        )
    )
    await asyncio.wait_for(connection.connect(), SAFETY_TIMEOUT_S)
    try:
        connection.ensure_connected()
        assert connection.account.trade_allowed
    finally:
        await connection.disconnect()


@pytest.mark.category(Category.EXECUTION)
async def test_execution_missing_tickets_return_the_terminals_verdict(scenario):
    session, _, _, _ = scenario
    cancelled = await session.cancel(symbol="BTCUSD.a", magic=0, tickets=(2**63 - 1,))
    modified = await session.modify(
        symbol="BTCUSD.a",
        magic=0,
        ticket=2**63 - 1,
        kind=CommandKind.LIMIT,
        price=1.0,
        trigger=0.0,
        expiry=0,
    )
    for answered in (cancelled, modified):
        assert len(answered.result) == 1
        row = answered.result[0]
        assert row.error != 0 or row.result["retcode"] > 0, row


@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_waits_deferred_chart_read_and_failed_chart_are_answered(scenario):
    session, _, control, url = scenario
    symbol = "__connector_missing_symbol__"
    since = time.time()
    try:
        await control.command(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
        with pytest.raises(NoPublisher) as deferred:
            await session.request(calls.Call.SYMBOL_INFO_TICK, symbol=symbol)
        assert deferred.value.retry_after_s == 1
    finally:
        await control.resume_terminal()
    with pytest.raises(EaError) as failed:
        await with_chart_service(
            url,
            asyncio.wait_for(
                session.deferring(calls.Call.SYMBOL_INFO_TICK, symbol=symbol), SAFETY_TIMEOUT_S
            ),
        )
    assert failed.value.last_error != 0
    opens = (await control.logs(since)).count(f"chart open sent: publisher {symbol}")
    with pytest.raises(EaError):
        await session.request(calls.Call.SYMBOL_INFO_TICK, symbol=symbol)
    log = await with_chart_service(
        url,
        until(
            lambda: control.logs(since),
            lambda text: text.count(f"chart open sent: publisher {symbol}") > opens,
            SAFETY_TIMEOUT_S,
            "a fresh open requested on the next use after a chart failure",
        ),
    )
    assert f"cannot open the publisher chart of {symbol}" in log, log


@pytest.mark.category(Category.EXECUTION)
async def test_waits_client_connects_as_a_fresh_hub_starts(tmp_path):
    image = os.environ.get("MT5_IMAGE_TEST")
    private = os.environ.get("MT5_FUNCTIONAL_ENV_FILE")
    if image is None or private is None:
        pytest.skip("functional certification supplies the image and settings")
    values = load(Path(private))
    runtime = Runtime(Redactor(values))
    name = "mt5-startup-" + uuid.uuid4().hex[:12]
    connection = None
    connected = False
    try:
        port = runtime.boot(image, name, Path(private))
        url = f"ws://127.0.0.1:{port}"

        async def listening():
            try:
                return await health(url)
            except (URLError, ConnectionError):
                return None

        await until(
            listening,
            lambda result: result is not None,
            SAFETY_TIMEOUT_S,
            "the new hub's listening socket",
        )
        connection = MT5Connection(
            MT5Config(
                account=int(values["MT5_LOGIN"]),
                server=values["MT5_SERVER"],
                ws_url=url,
                timeout_s=SAFETY_TIMEOUT_S,
            )
        )
        await asyncio.wait_for(connection.connect(), SAFETY_TIMEOUT_S)
        connected = True
        connection.ensure_connected()
        assert connection.account.trade_allowed
        runtime.authorized(name, values["MT5_SERVER"])
        runtime.healthy(name, port)
    finally:
        try:
            if connected:
                await connection.disconnect()
        finally:
            try:
                runtime.stop(name)
            finally:
                save_logs(runtime, name, tmp_path)
                runtime.cleanup()


# A second trader's magic, whose levels no exit of the first trader's explains.
OTHER_MAGIC = MAGIC + 1


async def _verdict(owner, row):
    assert (
        row.result["retcode"] == mirror.TRADE_RETCODE_PLACED
    ), f"command was not sent: retcode={row.result['retcode']}, error={row.error}"
    return await owner.first(verdict_of(row.result["request_id"]), SAFETY_TIMEOUT_S)


async def _opened(session, owner, info):
    """A minimum-volume market buy of the symbol opened under MAGIC, as the venue holds it."""
    sent = await session.submit(
        symbol=info.name,
        magic=MAGIC,
        comment="bracket-entry",
        side=CommandSide.BUY,
        kind=CommandKind.MARKET,
        volume=info.volume_min,
        price=0.0,
        trigger=0.0,
        expiry=0,
        deviation=50,
    )
    (row,) = sent.result
    filled = await _verdict(owner, row)
    assert filled.result["retcode"] == mirror.TRADE_RETCODE_DONE, filled.result
    (deal,) = (
        await session.deferring(calls.Call.HISTORY_DEALS_GET, ticket=filled.result["deal"])
    ).result

    async def held():
        return await _holding(session, info.name, deal.position_id)

    return await until(held, lambda holding: holding is not None, SAFETY_TIMEOUT_S, "the entry")


async def _holding(session, symbol, identifier):
    for holding in (await session.deferring(calls.Call.BRACKETS, symbol=symbol)).result:
        if holding.identifier == identifier:
            return holding
    return None


def _bracket(info, position, **fields):
    """A bracket intent for the position: a placement of the stop's first generation unless
    `fields` say otherwise."""
    return {
        "symbol": info.name,
        "magic": MAGIC,
        "position": position.identifier,
        "slot": CommandSlot.SL,
        "generation": 1,
        "sl": 0.0,
        "tp": 0.0,
        "expected_sl": 0.0,
        "expected_tp": 0.0,
        "kind": BracketKind.SET,
        "volume": 0.0,
    } | fields


def _levels(info, position):
    """A stop and a target 200 points from the position's open price."""
    distance = 200 * info.point
    return (
        round(position.price_open - distance, info.digits),
        round(position.price_open + distance, info.digits),
    )


def _at_digits(info, *levels):
    # MT5 normalizes a level to the symbol's digits as a double that can sit an ulp away from
    # Python's nearest double to the same decimal, so levels compare at those digits.
    return tuple(round(level, info.digits) for level in levels)


async def _flatten(session, owner, info):
    for position in (await session.deferring(calls.Call.POSITIONS_GET, symbol=info.name)).result:
        if position.magic == MAGIC:
            (row,) = (
                await session.close(
                    symbol=info.name,
                    magic=MAGIC,
                    comment="bracket-flat",
                    position=position.identifier,
                    side=CommandSide.SELL,
                    volume=position.volume,
                    deviation=50,
                )
            ).result
            await _verdict(owner, row)


async def _scenario_symbol(session, control):
    async def read(call, **arguments):
        return (await session.deferring(call, **arguments)).result

    selected = [row async for row in executable_symbols(read, print, 1)]
    (info,) = selected
    await session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    await session.subscribe(Subscription(Stream.TICKS, info.name))
    await publisher_ready(session, info.name)
    return info


async def _position(session, info, identifier):
    for position in (await session.deferring(calls.Call.POSITIONS_GET, symbol=info.name)).result:
        if position.identifier == identifier:
            return position
    return None


@pytest.mark.category(Category.EXECUTION)
async def test_execution_an_entrys_stop_and_target_sent_back_to_back_are_both_applied(scenario):
    session, owner, control, _ = scenario
    info = await _scenario_symbol(session, control)
    try:
        holding = await _opened(session, owner, info)
        position = await _position(session, info, holding.identifier)
        sl, tp = _levels(info, position)

        stop_sent, target_sent = await asyncio.gather(
            session.bracket(**_bracket(info, position, sl=sl)),
            session.bracket(
                **_bracket(info, position, slot=CommandSlot.TP, sl=sl, tp=tp, expected_sl=sl)
            ),
        )
        verdicts = [await _verdict(owner, sent.result[0]) for sent in (stop_sent, target_sent)]
        again = await session.bracket(
            **_bracket(
                info,
                position,
                slot=CommandSlot.TP,
                sl=sl,
                tp=tp,
                expected_sl=sl,
                expected_tp=tp,
                generation=2,
            )
        )
        if again.result[0].result["retcode"] == mirror.TRADE_RETCODE_PLACED:
            await _verdict(owner, again.result[0])
        settled = await _holding(session, info.name, position.identifier)

        assert [sent.result[0].result["retcode"] for sent in (stop_sent, target_sent)] == [
            mirror.TRADE_RETCODE_PLACED
        ] * 2
        assert [
            (verdict.record["position"], verdict.record["slot"], verdict.record["generation"])
            for verdict in verdicts
        ] == [(position.identifier, CommandSlot.SL, 1), (position.identifier, CommandSlot.TP, 1)]
        assert [verdict.result["retcode"] for verdict in verdicts] == [
            mirror.TRADE_RETCODE_DONE
        ] * 2
        assert settled.entries == ()
        assert _at_digits(info, settled.sl, settled.tp) == (sl, tp)
    finally:
        await _flatten(session, owner, info)
        await session.unsubscribe(Subscription(Stream.TICKS, info.name))
        await session.unsubscribe(Subscription(Stream.TRADE_TRANSACTIONS))


@pytest.mark.category(Category.EXECUTION)
async def test_execution_a_bracket_expecting_levels_the_position_does_not_hold_is_not_sent(
    scenario,
):
    session, owner, control, _ = scenario
    info = await _scenario_symbol(session, control)
    try:
        holding = await _opened(session, owner, info)
        position = await _position(session, info, holding.identifier)
        sl, tp = _levels(info, position)
        (placed,) = (await session.bracket(**_bracket(info, position, sl=sl))).result
        await _verdict(owner, placed)

        (stale,) = (
            await session.bracket(
                **_bracket(info, position, slot=CommandSlot.TP, sl=0.0, tp=tp, generation=1)
            )
        ).result
        unchanged = await _position(session, info, position.identifier)
        (current,) = (
            await session.bracket(
                **_bracket(info, position, slot=CommandSlot.TP, sl=sl, tp=tp, expected_sl=sl)
            )
        ).result

        assert (stale.result["retcode"], stale.error) == (mirror.TRADE_RETCODE_REQUOTE, 0)
        assert _at_digits(info, unchanged.sl, unchanged.tp) == (sl, 0.0)
        assert current.result["retcode"] == mirror.TRADE_RETCODE_PLACED
    finally:
        await _flatten(session, owner, info)
        await session.unsubscribe(Subscription(Stream.TICKS, info.name))
        await session.unsubscribe(Subscription(Stream.TRADE_TRANSACTIONS))


@pytest.mark.category(Category.EXECUTION)
async def test_execution_a_level_another_magic_set_is_read_and_cleared_by_its_slot(scenario):
    session, owner, control, _ = scenario
    info = await _scenario_symbol(session, control)
    try:
        holding = await _opened(session, owner, info)
        position = await _position(session, info, holding.identifier)
        _, tp = _levels(info, position)
        (theirs,) = (
            await session.bracket(
                **_bracket(info, position, magic=OTHER_MAGIC, slot=CommandSlot.TP, tp=tp)
            )
        ).result
        await _verdict(owner, theirs)
        read = await _holding(session, info.name, position.identifier)

        (cleared,) = (
            await session.bracket(
                **_bracket(
                    info,
                    position,
                    slot=CommandSlot.TP,
                    generation=0,
                    expected_tp=tp,
                    kind=BracketKind.CLEAR,
                )
            )
        ).result
        verdict = await _verdict(owner, cleared)
        after = await _position(session, info, position.identifier)

        assert _at_digits(info, read.tp) == (tp,)
        assert read.entries == ()
        assert verdict.record["generation"] == 0 and verdict.record["kind"] == BracketKind.CLEAR
        assert after.tp == 0.0
    finally:
        await _flatten(session, owner, info)
        await session.unsubscribe(Subscription(Stream.TICKS, info.name))
        await session.unsubscribe(Subscription(Stream.TRADE_TRANSACTIONS))
