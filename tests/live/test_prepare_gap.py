"""The controlled gap setup waits for the hub's own history completion."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import prepare_gap
import pytest

pytestmark = pytest.mark.unit


def test_the_gap_candidate_flattens_before_its_first_read_and_on_a_preparation_failure(
    monkeypatch, tmp_path
):
    events = []
    fixture = SimpleNamespace(provenance={"symbol": "BTCUSD.a.GAPTEST"})
    monkeypatch.setattr(prepare_gap.tickgen_gap, "load", lambda: fixture)
    monkeypatch.setattr(prepare_gap, "write", lambda *args: None)
    monkeypatch.setattr(prepare_gap, "native", lambda *args: events.append("native"))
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
    assert events == ["native", "candidate", "flat", "read", "flat"]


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
                return SimpleNamespace(result=SimpleNamespace(first_tick=0))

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
        }
        assert session.disconnected

    asyncio.run(exercise())
