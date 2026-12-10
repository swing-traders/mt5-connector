"""The image's health probe against a real hub: it asks the account EA for its connection to
the trade server and prints its last ping."""

import asyncio
import os
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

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


def _timed_probe(port: int) -> tuple[subprocess.CompletedProcess, float]:
    """The probe's run and its seconds from start to exit, as the runtime's timeout counts them."""
    started = time.monotonic()
    probe = _probe(port)
    return probe, time.monotonic() - started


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


async def test_a_terminal_that_never_answers_fails_within_the_images_healthcheck_timeout():
    hub, server, port = await run_hub()
    async with _ready_account(port) as account:
        loop = asyncio.get_running_loop()
        started = loop.time()
        probe, _request = await _probed(account, port, None)
        took_s = loop.time() - started
    server.close()

    assert probe.returncode == 1
    (line,) = probe.stdout.splitlines()
    assert line.startswith("terminal_info: ")
    assert took_s < 5


async def test_a_hub_that_stops_answering_through_the_close_still_has_the_probe_exit_in_time():
    hub, server, port = await run_hub()
    async with _ready_account(port) as account:
        probe = asyncio.create_task(asyncio.to_thread(_timed_probe, port))
        await account.request(timeout=10)
        # The hub serves on this loop: blocking it stalls the hub, its reply to the probe's close
        # included, past the image's healthcheck timeout.
        time.sleep(6)
        probe, took_s = await probe
    server.close()

    assert probe.returncode == 1
    (line,) = probe.stdout.splitlines()
    assert line.startswith("terminal_info: ") and "timed out" in line
    assert took_s < 5
