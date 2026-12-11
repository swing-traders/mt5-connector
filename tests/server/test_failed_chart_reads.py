"""Failed chart reads through the real hub and client session."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import MagicMock

import pytest
from ea_wire import FakeEa
from hub_doubles import (
    SAFETY_TIMEOUT_S,
    Consumer,
    eventually,
    health,
    health_of,
    run_hub,
    verified,
)

from mt5connector.client.config import MT5Config
from mt5connector.client.errors import EaError, MT5SymbolNotFoundError, NoPublisher
from mt5connector.client.hub import HubSession
from mt5connector.client.providers import _definition
from mt5connector.server.wire import binary, calls
from mt5connector.server.wire.push_wire import ChartRole
from mt5connector.wire import calls as client_calls


@asynccontextmanager
async def failed_chart(symbol, error):
    hub, server, port = await run_hub(retry_after_s=0.1)
    async with verified(port) as spawner:
        consumer = await Consumer.connect(port)
        session = HubSession(
            MT5Config(account=12345678, server="Broker-Demo", ws_url=f"ws://127.0.0.1:{port}"),
            asyncio.get_running_loop(),
            lambda frame: None,
            None,
            MagicMock(),
        )
        try:
            await consumer.ask(1, calls.Call.SYMBOL_INFO, symbol=symbol)
            await consumer.received()
            assert await spawner.received() == binary.OpenChart(ChartRole.PUBLISHER, symbol)
            await spawner.send(binary.ChartFailed(ChartRole.PUBLISHER, symbol, error))
            await spawner.send(binary.ChartStatus(1, 100, 0))
            await eventually(
                lambda: health(port)[1]["result"]["chart_count"] == 1,
                timeout=SAFETY_TIMEOUT_S,
            )
            await consumer.ask(2, calls.Call.SYMBOL_INFO, symbol=symbol)
            refused = await consumer.received(timeout=SAFETY_TIMEOUT_S)
            assert (refused.error.kind, refused.last_error) == (binary.ErrorKind.EA_ERROR, error)
            assert await spawner.received() == binary.OpenChart(ChartRole.PUBLISHER, symbol)
            await session.connect()
            yield session, spawner
        finally:
            await session.disconnect()
            await consumer.close()
            await spawner.close()
            server.close()
            await server.wait_closed()


async def test_an_unknown_symbol_chart_fails_the_provider_at_once():
    async with failed_chart("NOSUCH", 4301) as (session, _spawner):
        with pytest.raises(MT5SymbolNotFoundError) as refused:
            await asyncio.wait_for(_definition(session, "NOSUCH"), SAFETY_TIMEOUT_S)
        assert refused.value.symbol == "NOSUCH"


async def test_a_capacity_refusal_ends_deferring_reads_without_reopening():
    async with failed_chart("EURUSD", 4105) as (session, _spawner):
        with pytest.raises(EaError) as refused:
            await asyncio.wait_for(
                session.deferring(client_calls.Call.SYMBOL_INFO, symbol="EURUSD"), SAFETY_TIMEOUT_S
            )
        assert refused.value.last_error == 4105


async def test_scripted_4105_fails_once_without_retry_and_reports_chart_limit():
    async with failed_chart("EURUSD", 4105) as (session, spawner):
        port = spawner.ws.remote_address[1]
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        try:
            await spawner.send(binary.ChartStatus(73, 100, 73))
            await eventually(
                lambda: health(port)[0] == 200 and health(port)[1]["result"]["chart_count"] == 73
            )
            with pytest.raises(EaError) as refused:
                await asyncio.wait_for(
                    session.deferring(client_calls.Call.SYMBOL_INFO, symbol="EURUSD"),
                    SAFETY_TIMEOUT_S,
                )
            assert refused.value.last_error == 4105
            assert await spawner.received() == binary.OpenChart(ChartRole.PUBLISHER, "EURUSD")
            with pytest.raises(NoPublisher):
                await asyncio.wait_for(
                    session.request(client_calls.Call.SYMBOL_INFO, symbol="GBPUSD"),
                    SAFETY_TIMEOUT_S,
                )
            assert await spawner.received() == binary.OpenChart(ChartRole.PUBLISHER, "GBPUSD")
            status, body = await health_of(port)
            assert status == 200
            assert body["result"]["chart_limit"] is True
            assert body["result"]["chart_count"] == 73
        finally:
            await account.close()
            await execution.close()
