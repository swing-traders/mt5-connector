"""The image's health probe against a real hub: it asks the account EA for its connection to
the trade server and prints its last ping."""

import asyncio
import importlib.util
import os
import subprocess
import sys
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest
from ea_wire import FakeEa, answer, arguments_of, zeroed
from hub_doubles import eventually, health, run_hub, verified

from mt5connector.server.wire import binary, calls
from mt5connector.server.wire.binary import ErrorKind
from mt5connector.server.wire.push_wire import ChartRole

_PROBE = Path(__file__).parents[2] / "image" / "healthcheck.py"
_TERMINAL = calls.CALLS[calls.Call.TERMINAL_INFO].layout


@asynccontextmanager
async def _ready_account(port):
    async with verified(port) as spawner:
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        try:
            await eventually(lambda: health(port)[0] == 200)
            yield account
        finally:
            await account.close()
            await execution.close()
            await spawner.close()


def _probe(port: int) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(_PROBE)],
        env={**os.environ, "MT5_HUB_PORT": str(port)},
        capture_output=True,
        text=True,
        timeout=30,
    )


async def _probed(account, port: int, terminal_answer):
    """Runs the probe while the account EA answers, or leaves it unanswered for None."""
    probe = asyncio.create_task(asyncio.to_thread(_probe, port))
    request = await account.request(timeout=10)
    if terminal_answer is not None:
        await account.send(terminal_answer(request.request_id))
    return await probe, request


async def test_a_connected_terminal_passes_printing_its_last_ping_in_milliseconds():
    hub, server, port = await run_hub()
    async with _ready_account(port) as account:
        connected = zeroed(_TERMINAL, connected=True, ping_last=23_456)
        probe, request = await _probed(
            account,
            port,
            lambda request_id: answer(request_id, calls.Call.TERMINAL_INFO, connected),
        )
    server.close()

    assert arguments_of(request) == (calls.Call.TERMINAL_INFO, {})
    assert (probe.returncode, probe.stdout, probe.stderr) == (0, "ping_ms=23.456\n", "")


async def test_a_terminal_not_connected_to_its_trade_server_fails_naming_it():
    hub, server, port = await run_hub()
    async with _ready_account(port) as account:
        cut = zeroed(_TERMINAL, connected=False, ping_last=23_456)
        probe, _request = await _probed(
            account,
            port,
            lambda request_id: answer(request_id, calls.Call.TERMINAL_INFO, cut),
        )
    server.close()

    assert probe.returncode == 1
    assert probe.stdout == "terminal_info: the terminal is not connected to its trade server\n"


async def test_a_terminal_info_answered_with_an_error_fails_naming_it():
    hub, server, port = await run_hub()
    async with _ready_account(port) as account:
        failed = binary.AnswerError(ErrorKind.EA_ERROR, "TerminalInfoInteger failed")
        probe, _request = await _probed(
            account,
            port,
            lambda request_id: binary.Answer(request_id, 0, True, 0, error=failed),
        )
    server.close()

    assert probe.returncode == 1
    assert probe.stdout == "terminal_info: ea_error: TerminalInfoInteger failed\n"


@pytest.fixture
def healthcheck():
    spec = importlib.util.spec_from_file_location("healthcheck", _PROBE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _stalled_probe(monkeypatch, healthcheck, *, receive_wait):
    clock = SimpleNamespace(now=100.0)

    def http(url, *, timeout):
        clock.now += 0.5
        return nullcontext(SimpleNamespace(status=200))

    def connect(url, *, open_timeout):
        clock.now += 0.5
        return socket

    def recv(*, timeout):
        clock.now += timeout if receive_wait is None else receive_wait
        raise TimeoutError("timed out")

    def close():
        clock.now += socket.close_timeout

    socket = SimpleNamespace(send=lambda raw: None, recv=recv, close=close, close_timeout=10)
    monkeypatch.setenv("MT5_HUB_PORT", "9000")
    monkeypatch.setattr(healthcheck, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(healthcheck.urllib.request, "urlopen", http)
    monkeypatch.setattr(healthcheck, "connect", connect)
    return clock


def test_a_terminal_that_never_answers_fails_within_the_images_healthcheck_timeout(
    monkeypatch, healthcheck
):
    clock = _stalled_probe(monkeypatch, healthcheck, receive_wait=None)

    assert healthcheck.main() == 1

    assert clock.now - 100.0 < 5


def test_a_hub_that_stops_answering_through_the_close_still_has_the_probe_exit_in_time(
    monkeypatch, healthcheck
):
    clock = _stalled_probe(monkeypatch, healthcheck, receive_wait=1.0)

    assert healthcheck.main() == 1

    assert clock.now - 100.0 < 5
