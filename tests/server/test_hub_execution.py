"""The execution EA's startup, health and permanent chart lifetime."""

import time
from types import SimpleNamespace

import pytest
from ea_wire import FakeEa
from hub_doubles import SAFETY_TIMEOUT_S, Consumer, eventually, health, health_of, run_hub, verified

from mt5connector.server import ws_server
from mt5connector.server.wire import binary
from mt5connector.server.wire.push_wire import ChartRole, Stream, Subscription


async def test_spawner_hello_requests_execution_beside_account_without_an_order():
    hub, server, port = await run_hub()
    spawner = await FakeEa.connect(port, ChartRole.SPAWNER, "EURUSD")
    try:
        assert await spawner.received() == binary.OpenChart(ChartRole.ACCOUNT, "EURUSD")
        assert await spawner.received() == binary.OpenChart(ChartRole.EXECUTION, "EURUSD")
    finally:
        await spawner.close()
        server.close()
        await server.wait_closed()


async def test_health_waits_for_execution_hello_and_names_it_again_on_disconnect():
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        # No idle sweep runs here: the one open after the disconnect is the EA's re-request.
        spawner.ignored = frozenset()
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        execution = None
        try:
            await eventually(lambda: health(port)[1]["result"]["account"], timeout=SAFETY_TIMEOUT_S)
            status, body = await health_of(port)
            assert status == 503
            assert body["error"] == "no execution EA is connected"
            assert body["result"]["execution"] is False

            execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
            await eventually(
                lambda: health(port)[1]["result"]["execution"], timeout=SAFETY_TIMEOUT_S
            )
            status, body = await health_of(port)
            assert (status, body["ok"], body["result"]["execution"]) == (200, True, True)

            await execution.close()
            assert await spawner.received() == binary.OpenChart(ChartRole.EXECUTION, "EURUSD")
            status, body = await health_of(port)
            assert status == 503
            assert body["error"] == "no execution EA is connected"
            assert body["result"]["execution"] is False
        finally:
            if execution is not None:
                await execution.close()
            await account.close()
    server.close()
    await server.wait_closed()


@pytest.mark.parametrize("connected", [False, True])
async def test_execution_chart_stays_open_past_idle_period(monkeypatch, connected):
    hub, server, port = await run_hub()
    async with verified(port) as spawner:
        execution = None
        try:
            if connected:
                execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
                await eventually(
                    lambda: health(port)[1]["result"]["execution"], timeout=SAFETY_TIMEOUT_S
                )
            future = time.monotonic() + 1_000
            monkeypatch.setattr(
                ws_server, "time", SimpleNamespace(monotonic=lambda: future, time=time.time)
            )
            hub.close_idle_charts()
            consumer = await Consumer.connect(port)
            await consumer.subscribed(1, Subscription(Stream.TICKS, "AUDUSD"))
            assert await spawner.received(timeout=SAFETY_TIMEOUT_S) == binary.OpenChart(
                ChartRole.PUBLISHER, "AUDUSD"
            )
            await consumer.close()
        finally:
            if execution is not None:
                await execution.close()
    server.close()
    await server.wait_closed()
