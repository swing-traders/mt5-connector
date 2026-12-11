"""The controlled gap setup waits for the hub's own history completion."""

import asyncio
import subprocess
import sys
import time
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import prepare_gap
import pytest

from mt5connector.server.hub_resync import Resync
from mt5connector.server.settings import read_hub_settings
from mt5connector.server.wire.broker_clock import BrokerClock

pytestmark = pytest.mark.unit


def test_verified_custom_import_is_available_without_a_broker_restoration(tmp_path):
    symbol = "BTCUSD.a.GAPTEST"
    month = tmp_path / "Custom" / "ticks" / symbol / "202611.tkc"
    month.parent.mkdir(parents=True)
    month.write_bytes(b"frozen custom import")

    def command(*arguments):
        index = arguments.index("-c")
        done = subprocess.run(
            [sys.executable, *arguments[index : index + 2], str(tmp_path), symbol],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert done.returncode == 0, done.stdout + done.stderr

    runtime = SimpleNamespace(command=command)
    prepare_gap.record_import(runtime, "image", "volume", symbol)
    settings = read_hub_settings({"MT5_HISTORY_STORE": str(tmp_path)})
    clock = BrokerClock(settings.broker_tz, timedelta(hours=settings.broker_offset_hours))
    resync = Resync(
        clock,
        settings,
        ready=lambda: True,
        release=lambda symbol: pytest.fail("an imported custom symbol was released for deletion"),
        closed_at=lambda symbol: 0,
        monotonic=time.monotonic,
        request=lambda *args: pytest.fail("a broker restoration was requested"),
    )
    assert resync.unsettled(symbol, int(time.time())) == ""
    assert month.read_bytes() == b"frozen custom import"


def test_the_gap_candidate_flattens_before_its_first_read_and_on_a_preparation_failure(
    monkeypatch, tmp_path
):
    events = []
    fixture = SimpleNamespace(provenance={"symbol": "BTCUSD.a.GAPTEST"})
    monkeypatch.setattr(prepare_gap.tickgen_gap, "load", lambda: fixture)
    monkeypatch.setattr(prepare_gap, "write", lambda *args: None)
    monkeypatch.setattr(prepare_gap, "native", lambda *args: events.append("native"))
    monkeypatch.setattr(prepare_gap, "record_import", lambda *args: events.append("import-record"))
    monkeypatch.setattr(
        prepare_gap.prepare_tickgen, "start_candidate", lambda *args: events.append("candidate")
    )

    async def flat(runtime, port):
        events.append("flat")

    async def completed(runtime, port, symbol):
        events.append("read")
        raise RuntimeError("preparation failed")

    monkeypatch.setattr(prepare_gap, "confirm_flat", flat)
    monkeypatch.setattr(prepare_gap, "completed", completed)
    runtime = MagicMock()
    arguments = SimpleNamespace(output=tmp_path / "gap", image="image", name="gap", port=12345)
    with pytest.raises(RuntimeError, match="preparation failed"):
        prepare_gap.prepare(arguments, runtime, {})
    assert events == ["native", "import-record", "candidate", "flat", "read", "flat"]


def test_gap_setup_waits_for_the_hubs_ranges_completion(monkeypatch):
    async def exercise():
        ready = asyncio.Event()
        requested = asyncio.Event()

        class Session:
            disconnected = False

            async def request(self, call):
                return SimpleNamespace(result=SimpleNamespace(name="name", company="company"))

            async def deferring(self, call, **arguments):
                assert call is prepare_gap.calls.Call.RANGES
                assert arguments == {"symbol": "BTCUSD.a.GAPTEST"}
                requested.set()
                await ready.wait()
                return SimpleNamespace(
                    result=SimpleNamespace(first_tick=0, claimable_through=123, resync_failure="")
                )

            async def disconnect(self):
                self.disconnected = True

        session = Session()

        async def connected(runtime, port):
            assert port == 12345
            return session

        monkeypatch.setattr(prepare_gap, "connected", connected)

        async def waiting(port, awaitable, description):
            return await awaitable

        runtime = SimpleNamespace(
            redact=SimpleNamespace(hide=lambda *values: None), waiting=waiting
        )
        operation = asyncio.create_task(prepare_gap.completed(runtime, 12345, "BTCUSD.a.GAPTEST"))
        await requested.wait()
        assert not operation.done()
        ready.set()
        assert await operation == {
            "first_tick": 0,
            "claimable_through": 123,
            "resync_failure": "",
        }
        assert session.disconnected

    asyncio.run(exercise())


def test_a_hub_reported_resync_failure_refuses_the_reload(monkeypatch):
    class Session:
        async def request(self, call):
            return SimpleNamespace(result=SimpleNamespace(name="name", company="company"))

        async def deferring(self, call, **arguments):
            return SimpleNamespace(result=SimpleNamespace(resync_failure="month failed"))

        async def disconnect(self):
            pass

    async def connected(runtime, port):
        return Session()

    monkeypatch.setattr(prepare_gap, "connected", connected)

    async def waiting(port, awaitable, description):
        return await awaitable

    runtime = SimpleNamespace(redact=SimpleNamespace(hide=lambda *values: None), waiting=waiting)
    with pytest.raises(RuntimeError, match="month failed"):
        asyncio.run(prepare_gap.completed(runtime, 1, "BTCUSD.a.GAPTEST"))
