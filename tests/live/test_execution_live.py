"""Execution intents under publisher load, using the image's native order timing records."""

import asyncio
import os
import time
import uuid
from pathlib import Path
from statistics import median
from urllib.error import URLError
from urllib.parse import urlsplit

import pytest
from certification import SAFETY_TIMEOUT_S, ProbeCommand, health, until, with_chart_service
from test_hub_certification import symbols_for
from test_hub_live import refused_order
from test_spawner_live import never_charted
from test_spawner_live import scenario as scenario

from functional.categories import Category
from functional.evidence import save_logs
from functional.execution_burst import (
    ALLOWANCE_US,
    Burst,
    Phase,
    judge,
    timed,
    wait_for_timing,
)
from functional.runtime import Runtime
from functional.settings import Redactor, load
from mt5connector.client.config import MT5Config
from mt5connector.client.connection import MT5Connection
from mt5connector.client.errors import EaError, NoPublisher, NotReady, NotServed
from mt5connector.wire import binary, calls
from mt5connector.wire.history_wire import Series
from mt5connector.wire.push_wire import CommandKind, Stream, Subscription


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
        log = await asyncio.to_thread(wait_for_timing, burst)
        assert judge(burst, log), log
        assert burst.verdicts_matched(), log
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
        await burst.unloaded(1, Phase.BEFORE)
        symbol = burst.symbols[0]
        entry = burst.entry(1, Phase.BURST, 1, 0)
        await asyncio.gather(
            burst.nodes[0].session.subscribe(Subscription(Stream.BARS, symbol, Series.M15)),
            burst.entered(entry, burst.entry_intent(entry)),
        )
        await burst.flatten()
        await burst.unloaded(1, Phase.AFTER)
        log = await asyncio.to_thread(wait_for_timing, burst)
        records = timed(burst.entries, log)
        baseline = median(record.lower for record in records if record.entry.phase != Phase.BURST)
        loaded = next(record for record in records if record.entry.phase == Phase.BURST)
        assert loaded.upper is not None and loaded.upper - baseline <= ALLOWANCE_US, log
        assert burst.verdicts_matched(), log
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
    since = time.time()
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
        assert not reading.done(), "the publisher's cold count has already finished"
        intent = {**refused_order(info, info.point), "comment": f"cold-{time.monotonic_ns():x}"}
        answered = await session.submit(**intent)
        assert len(answered.result) == 1 and answered.result[0].result["retcode"] > 0
        log = await until(
            lambda: control.logs(since),
            lambda text: f"comment={intent['comment']}" in text and "E_READ=" in text,
            SAFETY_TIMEOUT_S,
            "the execution EA's native timing record",
        )
        native = [
            line
            for line in log.splitlines()
            if f"comment={intent['comment']}" in line and "E_READ=" in line
        ]
        assert len(native) == 1, log
        assert "position=0 " in native[0], native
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
