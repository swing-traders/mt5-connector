"""Terminal-free tests of certification's client-side preparation."""

import asyncio
import json
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from urllib.error import URLError

import certification as certification_helpers
import conftest as live_fixtures
import pytest
import test_account_pacing as account_pacing
import test_ea_scheduling as scheduling
import test_execution_live as execution_live
import test_first_tick as first_tick
import test_history_busy as history_busy
import test_hub_certification as hub_certification
import test_spawner_live as spawner_live
import test_spawner_open_order as spawner_open_order
from certification import (
    COLD_READ_SYMBOL,
    HISTORY_SYMBOLS,
    SAFETY_TIMEOUT_S,
    ProbeCommand,
    ProbeEvent,
    Throwaway,
    container_log_time,
    journal_after,
    journal_event_time,
    listed_charts,
    publisher_ready,
    retained_publisher_closes,
    until,
)
from test_hub_certification import close_backlog
from test_hub_certification import (
    restart_loses_an_inflight_read_refuses_outage_and_replays_subscriptions as run_restart,
)

from functional.certify import FillCapability
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import ChartRole, Stream, Subscription

pytestmark = pytest.mark.unit


@pytest.fixture
def probe_control(monkeypatch, tmp_path):
    for key, value in {
        "MT5_CERT_CONTAINER": "owned-test",
        "MT5_CERT_NETWORK": "owned-network",
        "MT5_CERT_PROBE_FILE": str(tmp_path / "probe.tsv"),
        "MT5_CERT_RUNTIME": "podman",
    }.items():
        monkeypatch.setenv(key, value)
    return Throwaway()


@pytest.fixture
def owned_terminal(monkeypatch, tmp_path):
    monkeypatch.setenv("MT5_IMAGE_TEST", "test-image")
    monkeypatch.setenv("MT5_FUNCTIONAL_ENV_FILE", "unused-settings")
    monkeypatch.setattr(live_fixtures, "load", lambda path: {"MT5_SERVER": "test-server"})
    monkeypatch.setattr(live_fixtures, "write", lambda path, values: path.touch())
    runtime = MagicMock()
    runtime.containers = []
    runtime.command.side_effect = lambda *args, **kwargs: (
        "127.0.0.1:9000\n" if args[1] == "port" else "probe rows\n"
    )
    runtime.redact.side_effect = lambda text: text
    monkeypatch.setattr(live_fixtures, "Redactor", lambda values: runtime.redact)
    monkeypatch.setattr(live_fixtures, "Runtime", lambda redactor: runtime)
    monkeypatch.setattr(live_fixtures, "Throwaway", lambda: SimpleNamespace(probe_file="/probe"))
    monkeypatch.setattr(
        certification_helpers,
        "health",
        AsyncMock(return_value=(HTTPStatus.OK, {"result": {"spawner": True}})),
    )
    monkeypatch.setattr(
        live_fixtures,
        "read_health",
        MagicMock(return_value=(HTTPStatus.OK, {"result": {"spawner": True}})),
    )
    return runtime, SimpleNamespace(mktemp=lambda name: tmp_path)


async def test_shared_terminal_flattens_and_cleans_up_inside_a_running_loop(
    monkeypatch, tmp_path, owned_terminal
):
    runtime, _factory = owned_terminal
    caller_thread = threading.get_ident()
    caller_loop = asyncio.get_running_loop()
    loops = []
    events = []

    async def flat(owner, port):
        assert owner is runtime and port == 9000
        assert threading.get_ident() != caller_thread
        loop = asyncio.get_running_loop()
        assert loop is not caller_loop
        loops.append(loop)
        await asyncio.sleep(0)
        events.append("flat")

    def save_logs(arguments, *, stdout, stderr, check):
        stdout.write("terminal log\n")
        events.append("logs")

    def cleanup():
        events.append("cleanup")
        runtime.containers.clear()

    monkeypatch.setattr(live_fixtures, "confirm_flat", flat)
    monkeypatch.setattr(live_fixtures.subprocess, "run", save_logs)
    runtime.cleanup.side_effect = cleanup
    with live_fixtures.shared_spawner_terminal(tmp_path) as (url, _control):
        assert url == "ws://127.0.0.1:9000"
        assert events == ["flat"]
        events.append("case")
    assert events == ["flat", "case", "flat", "logs", "cleanup"]
    assert len(loops) == 2 and loops[0] is not loops[1]
    assert all(loop.is_closed() for loop in loops)
    assert not (tmp_path / "private.env").exists()
    assert (tmp_path / "terminal-hub.log").read_text() == "terminal log\n"
    assert any(call.args[1:3] == ("network", "rm") for call in runtime.command.call_args_list)
    assert asyncio.get_running_loop() is caller_loop


def test_broker_egress_is_separate_from_the_published_control_route(
    monkeypatch, tmp_path, owned_terminal
):
    runtime, _factory = owned_terminal
    monkeypatch.setattr(live_fixtures, "confirm_flat", AsyncMock())
    monkeypatch.setattr(live_fixtures.subprocess, "run", MagicMock())
    with live_fixtures.shared_spawner_terminal(tmp_path):
        commands = [call.args for call in runtime.command.call_args_list]
        run = next(arguments for arguments in commands if arguments[1] == "run")
        name = run[run.index("--name") + 1]
        assert run[run.index("--network") + 1] == name + "-control"
        assert (
            "podman",
            "network",
            "create",
            "--internal",
            name + "-control",
        ) in commands
        assert ("podman", "network", "connect", name + "-network", name) in commands


async def test_podman_broker_outage_preserves_the_published_control_interfaces(
    monkeypatch, probe_control
):
    run = AsyncMock(return_value="1234\n")
    monkeypatch.setattr(probe_control, "run", run)
    await probe_control.cut_network()
    await probe_control.restore_network()
    await probe_control.restore_network()
    assert [call.args for call in run.call_args_list] == [
        ("inspect", "--format", "{{.State.Pid}}", "owned-test"),
        (
            "unshare",
            "nsenter",
            "--target",
            "1234",
            "--net",
            "ip",
            "route",
            "add",
            "unreachable",
            "default",
            "metric",
            "0",
        ),
        ("inspect", "--format", "{{.State.Pid}}", "owned-test"),
        (
            "unshare",
            "nsenter",
            "--target",
            "1234",
            "--net",
            "ip",
            "route",
            "del",
            "unreachable",
            "default",
            "metric",
            "0",
        ),
    ]


async def test_docker_broker_outage_detaches_and_restores_the_dedicated_network(
    monkeypatch, probe_control
):
    monkeypatch.setattr(probe_control, "runtime", "/usr/bin/docker")
    run = AsyncMock()
    monkeypatch.setattr(probe_control, "run", run)
    await probe_control.cut_network()
    await probe_control.restore_network()
    await probe_control.restore_network()
    assert [call.args for call in run.call_args_list] == [
        ("network", "disconnect", "owned-network", "owned-test"),
        ("network", "connect", "owned-network", "owned-test"),
    ]


@pytest.mark.parametrize("log_failure", [None, "read-error", "timeout"])
@pytest.mark.parametrize("flat_failure", [False, True])
def test_session_teardown_confirms_flat_before_saving_logs(
    monkeypatch, tmp_path, owned_terminal, log_failure, flat_failure
):
    runtime, factory = owned_terminal
    events = []

    async def flat(owner, port):
        assert owner is runtime and port == 9000
        events.append("flat")
        if flat_failure and len(events) == 2:
            raise RuntimeError("account is not flat")

    monkeypatch.setattr(live_fixtures, "confirm_flat", flat)
    log_errors = {
        "read-error": OSError("log read failed"),
        "timeout": subprocess.TimeoutExpired("podman logs", 60),
    }
    log_bytes = b"terminal line\nhub line\n" * 1024

    def save_logs(arguments, *, stdout, stderr, check):
        assert events == ["flat", "flat"]
        assert arguments == ["podman", "logs", runtime.containers[0]]
        assert stderr is subprocess.STDOUT and check
        stdout.buffer.write(log_bytes)
        events.append("logs")
        if log_failure is not None:
            raise log_errors[log_failure]

    monkeypatch.setattr(live_fixtures.subprocess, "run", save_logs)
    terminal = live_fixtures.spawner_terminal.__wrapped__(factory)
    next(terminal)
    if log_failure is not None:
        with pytest.raises(RuntimeError, match=runtime.containers[0]):
            next(terminal)
    elif flat_failure:
        with pytest.raises(RuntimeError, match="account is not flat"):
            next(terminal)
    else:
        with pytest.raises(StopIteration):
            next(terminal)
    assert events == ["flat", "flat", "logs"]
    assert (tmp_path / "terminal-hub.log").read_bytes() == log_bytes
    assert (tmp_path / "probe.tsv").read_text() == "probe rows\n"
    assert not (tmp_path / "private.env").exists()
    if log_failure is None:
        runtime.cleanup.assert_called_once_with()
    else:
        runtime.cleanup.assert_not_called()


@pytest.mark.parametrize("spawner_terminal_category", [False, True])
def test_a_spawner_terminal_category_takes_the_shared_terminal_whatever_its_narrowing(
    monkeypatch, spawner_terminal_category
):
    requested = []
    if spawner_terminal_category:
        monkeypatch.setenv("MT5_FUNCTIONAL_SPAWNER_TERMINAL", "1")
    else:
        monkeypatch.delenv("MT5_FUNCTIONAL_SPAWNER_TERMINAL", raising=False)
    live_fixtures.shared_terminal_flatten.__wrapped__(
        SimpleNamespace(getfixturevalue=requested.append)
    )
    if spawner_terminal_category:
        assert requested == ["spawner_terminal"]
    else:
        assert requested == []


@pytest.fixture(
    params=[
        (HTTPStatus.SERVICE_UNAVAILABLE, False),
        (HTTPStatus.OK, False),
        (HTTPStatus.SERVICE_UNAVAILABLE, True),
    ]
)
def unavailable_chart_service(request, monkeypatch):
    status, spawner = request.param
    body = {
        "error": "chart service unavailable",
        "result": {"spawner": spawner, "chart_count": None, "chart_limit": False},
    }
    monkeypatch.setattr(certification_helpers, "health", AsyncMock(return_value=(status, body)))
    monkeypatch.setattr(live_fixtures, "read_health", MagicMock(return_value=(status, body)))
    return body


def test_shared_terminal_requires_chart_service(
    monkeypatch, owned_terminal, unavailable_chart_service
):
    runtime, factory = owned_terminal
    monkeypatch.setattr(live_fixtures, "confirm_flat", AsyncMock())
    monkeypatch.setattr(live_fixtures.subprocess, "run", MagicMock())
    terminal = live_fixtures.spawner_terminal.__wrapped__(factory)
    with pytest.raises(AssertionError) as failure:
        next(terminal)
    assert str(unavailable_chart_service) in str(failure.value)
    runtime.cleanup.assert_called_once_with()


@pytest.fixture
def healthy_chart_service(monkeypatch):
    observed = AsyncMock(return_value=(HTTPStatus.OK, {"result": {"spawner": True}}))
    monkeypatch.setattr(certification_helpers, "health", observed)
    return observed


@pytest.fixture(params=["observed", "autouse"])
def scenario_boundary(request, monkeypatch):
    session = SimpleNamespace(
        connect=AsyncMock(),
        disconnect=AsyncMock(),
        received=SimpleNamespace(handed=[], frames=[]),
    )
    monkeypatch.setattr(scheduling, "ObservedSession", lambda: session)
    monkeypatch.setattr(
        spawner_live,
        "synced",
        AsyncMock(
            return_value=SimpleNamespace(
                result=SimpleNamespace(trade_mode=mirror.ACCOUNT_TRADE_MODE_DEMO)
            )
        ),
    )
    monkeypatch.setattr(hub_certification, "assert_flat", AsyncMock())

    @asynccontextmanager
    async def boundary(control):
        if request.param == "observed":
            async with spawner_live.observed_scenario(control, "ws://test") as value:
                yield value
        else:
            monkeypatch.setenv("MT5_FUNCTIONAL", "1")
            owner = SimpleNamespace(
                module=SimpleNamespace(__name__="test_ea_scheduling"),
                getfixturevalue=lambda name: ("ws://test", control),
            )
            scenario = live_fixtures.certification_terminal.__wrapped__(owner, monkeypatch)
            try:
                yield await anext(scenario)
            finally:
                await scenario.aclose()

    return boundary


async def test_scenario_requires_chart_service_before_preparation(
    monkeypatch, unavailable_chart_service, scenario_boundary
):
    monkeypatch.setattr(certification_helpers, "SAFETY_TIMEOUT_S", 0)
    control = SimpleNamespace(begin_scenario=AsyncMock(), observations=AsyncMock())
    with pytest.raises(AssertionError) as failure:
        async with scenario_boundary(control):
            pytest.fail("unhealthy scenario started")
    assert failure.value.args == (unavailable_chart_service,)
    control.begin_scenario.assert_not_awaited()
    control.observations.assert_not_awaited()


async def test_scenario_waits_for_entry_recovery(monkeypatch, scenario_boundary):
    unhealthy_seen = asyncio.Event()
    restored = asyncio.Event()
    healthy = {"result": {"spawner": True}}
    bad = {"error": "recovering", "result": {"spawner": False}}

    async def health(url):
        if not restored.is_set():
            unhealthy_seen.set()
            return HTTPStatus.SERVICE_UNAVAILABLE, bad
        return HTTPStatus.OK, healthy

    rows = [
        SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=index, symbol=f"S{index}")
        for index in range(3)
    ]
    control = SimpleNamespace(
        begin_scenario=AsyncMock(), observations=AsyncMock(return_value=rows), logs=AsyncMock()
    )
    monkeypatch.setattr(certification_helpers, "health", health)

    async def enter():
        async with scenario_boundary(control):
            assert restored.is_set()
            assert control.observations.await_count

    pending = asyncio.create_task(enter())
    try:
        await asyncio.wait_for(unhealthy_seen.wait(), 1)
        assert not pending.done()
        control.begin_scenario.assert_not_awaited()
        restored.set()
        await asyncio.wait_for(pending, 3)
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
    control.begin_scenario.assert_awaited_once_with()


@pytest.mark.parametrize("cleanup_completes", [False, True])
async def test_scenario_rejects_health_lost_during_cleanup(
    monkeypatch, scenario_boundary, cleanup_completes
):
    lost = asyncio.Event()
    cancelled = asyncio.Event()
    body = {"error": "no spawner is connected", "result": {"spawner": False}}

    async def health(url):
        if lost.is_set():
            return HTTPStatus.SERVICE_UNAVAILABLE, body
        return HTTPStatus.OK, {"result": {"spawner": True}}

    async def observations():
        lost.set()
        if cleanup_completes:
            return [
                SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=index, symbol=f"S{index}")
                for index in range(3)
            ]
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    control = SimpleNamespace(begin_scenario=AsyncMock(), observations=observations)
    monkeypatch.setattr(certification_helpers, "health", health)

    async def enter():
        async with scenario_boundary(control):
            pytest.fail("scenario started after chart service was lost during cleanup")

    with pytest.raises(AssertionError) as failure:
        await asyncio.wait_for(enter(), 3)
    assert failure.value.args == (body,)
    if not cleanup_completes:
        assert cancelled.is_set()


async def test_the_terminal_host_pid_is_its_one_terminal64_process(probe_control, monkeypatch):
    listing = (
        "HPID    COMMAND\n"
        "5100    /bin/sh /opt/mt5/entrypoint.sh\n"
        "5170    start.exe /exec /home/mt5/.wine/drive_c/Program Files/MetaTrader 5/"
        "terminal64.exe /config:setup.ini /portable\n"
        "5180    C:\\Program Files\\MetaTrader 5\\terminal64.exe /config:setup.ini /portable\n"
        "5190    C:\\windows\\system32\\services.exe\n"
    )
    monkeypatch.setattr(probe_control, "run", AsyncMock(return_value=listing))
    assert await probe_control.terminal_host_pid() == 5180
    probe_control.run.return_value = listing.replace("terminal64", "metaeditor64")
    with pytest.raises(AssertionError, match="expected one terminal process"):
        await probe_control.terminal_host_pid()


def probe_reply(rows):
    start = "".join(rows.splitlines(keepends=True)[:2])
    return f"{len(rows.encode())}\n{json.dumps(start)}\n{rows}"


async def test_probe_observations_read_only_complete_new_rows_and_keep_snapshots(probe_control):
    probe = Path(probe_control.probe_file)

    async def run(*arguments):
        process = await asyncio.create_subprocess_exec(
            sys.executable, *arguments[3:], stdout=asyncio.subprocess.PIPE
        )
        stdout, _ = await process.communicate()
        assert process.returncode == 0
        return stdout.decode()

    probe_control.run = run
    header = (
        "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
        "\tvalue\tlast_error\tchart_count\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
    )
    start = "1\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    added = "2\tCHART_ADDED\tCAF\u00c9\t42\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    probe.write_text(header + start)
    first = await probe_control.observations()
    assert len(first) == 1
    incomplete = added.encode()[: added.encode().index(b"\xc3") + 1]
    with probe.open("ab") as output:
        output.write(incomplete)
    assert await probe_control.observations() == first
    with probe.open("ab") as output:
        output.write(added.encode()[len(incomplete) :])
    second = await probe_control.observations()
    assert len(first) == 1 and len(second) == 2
    assert second[0] == first[0]
    assert second[1].symbol == "CAF\u00c9"
    kept = list(second)
    second.clear()
    assert await probe_control.observations() == kept
    # A reloaded probe can replace its file with more bytes than the old offset.
    restarted = start.replace("1\tSTART", "3\tSTART")
    probe.write_text(header + restarted + added * 3)
    third = await probe_control.observations()
    assert len(third) == 4 and third[0].microseconds == 3
    assert len(kept) == 2
    probe.write_text(header + restarted)
    assert len(await probe_control.observations()) == 1


async def test_probe_observations_yield_during_a_large_first_read(probe_control):
    header = (
        "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
        "\tvalue\tlast_error\tchart_count\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
    )
    row = "1\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    probe_control.run = AsyncMock(return_value=probe_reply(header + row * 1024))
    progress = []
    reading = asyncio.create_task(probe_control.observations())

    async def sibling():
        while not reading.done():
            progress.append(True)
            await asyncio.sleep(0)

    await asyncio.gather(reading, sibling())
    assert len(reading.result()) == 1024
    assert progress, "a large first read held the event loop until it finished"


@pytest.mark.parametrize(
    ("startup_error", "fail_before_kill"),
    [
        (URLError("not listening"), False),
        (ConnectionResetError(104, "reset"), False),
        (ConnectionRefusedError(111), False),
        (None, True),
    ],
    ids=["url-error", "connection-reset", "connection-refused", "pre-kill-failure"],
)
async def test_restart_readiness_retries_startup_disconnects_then_verifies_replay(
    monkeypatch, tmp_path, startup_error, fail_before_kill
):
    pending = asyncio.get_running_loop().create_future()
    symbol = "TEST"
    session = SimpleNamespace(subscribe=AsyncMock())
    terminal = SimpleNamespace(
        paused=False, killed=False, paused_at_kill=None, resumed_after_kill=False
    )

    async def request(call, **arguments):
        if call is calls.Call.COPY_TICKS_RANGE:
            return await pending
        raise hub_certification.NotSent("hub is restarting")

    async def kill(*arguments):
        if arguments[0] == "exec":
            return "probe before restart\n"
        assert (tmp_path / "probe-before-restart.tsv").read_text() == "probe before restart\n"
        terminal.paused_at_kill = terminal.paused
        terminal.killed = True
        pending.set_exception(hub_certification.ResponseLost("hub was killed"))

    async def command(operation, symbol, *, pause_terminal=False):
        if pause_terminal:
            terminal.paused = True

    async def resume_terminal():
        terminal.resumed_after_kill = terminal.killed
        terminal.paused = False

    session.request = request
    events = []

    async def deferring(call, **arguments):
        events.append((call, observed_health.await_count))
        return SimpleNamespace(result=SimpleNamespace(currency="USD"))

    async def first(matches, timeout_s):
        events.append(("ticks", observed_health.await_count))

    session.deferring = deferring
    control = SimpleNamespace(
        container="owned-test",
        probe_file="/probe/rows.tsv",
        run=AsyncMock(side_effect=kill),
        start=AsyncMock(),
        command=command,
        resume_terminal=resume_terminal,
    )
    owner = SimpleNamespace(frames=[object()], handed=[object()], first=first)
    monkeypatch.setattr(hub_certification, "SYMBOL", symbol)
    monkeypatch.setattr(hub_certification, "publisher_ready", AsyncMock())
    monkeypatch.setattr(hub_certification, "ask", AsyncMock())
    observed_health = AsyncMock(
        side_effect=[
            (
                RuntimeError("health failed before kill")
                if fail_before_kill
                else (
                    HTTPStatus.OK,
                    {"result": {"pending": [{"role": "history", "symbol": COLD_READ_SYMBOL}]}},
                )
            ),
            startup_error,
            (HTTPStatus.SERVICE_UNAVAILABLE, {}),
            (HTTPStatus.OK, {}),
        ]
    )
    monkeypatch.setattr(hub_certification, "health", observed_health)

    async def promptly(read, accepts, seconds, description, **kwargs):
        return await until(read, accepts, seconds, description, interval=0)

    monkeypatch.setattr(hub_certification, "until", promptly)
    if fail_before_kill:
        with pytest.raises(RuntimeError, match="health failed before kill"):
            await run_restart((session, owner), control, tmp_path)
        assert not terminal.killed
        assert not terminal.paused
        return

    await run_restart((session, owner), control, tmp_path)
    assert terminal.killed and terminal.paused_at_kill
    assert terminal.paused and not terminal.resumed_after_kill
    control.start.assert_awaited_once_with()
    assert owner.frames == [] and owner.handed == []
    # Every startup outcome observed, then the replacement's ticks, then its answered read.
    assert events == [("ticks", 4), (calls.Call.ACCOUNT_INFO, 4)]


async def test_publisher_preparation_keeps_the_sessions_deferral_lifetime(monkeypatch):
    entered = asyncio.Event()
    released = asyncio.Event()
    answer = object()

    async def deferred(call, **arguments):
        entered.set()
        await released.wait()
        return answer

    session = AsyncMock()
    monkeypatch.setattr(
        certification_helpers,
        "health",
        AsyncMock(return_value=(HTTPStatus.OK, {"result": {"spawner": True}})),
    )
    session.deferring.side_effect = deferred
    pending = asyncio.create_task(publisher_ready(session, "TEST"))
    try:
        await entered.wait()
        assert not pending.done()
        released.set()
        assert await pending is answer
        session.deferring.assert_awaited_once_with(calls.Call.SYMBOL_INFO_TICK, symbol="TEST")
    finally:
        if not pending.done():
            pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


async def test_publisher_wait_fails_with_health_body_and_cancels_read(monkeypatch):
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    body = {"error": "no spawner is connected", "result": {"spawner": False}}

    async def deferred(call, **arguments):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    async def lost(url):
        await entered.wait()
        return HTTPStatus.SERVICE_UNAVAILABLE, body

    session = SimpleNamespace(deferring=deferred, _config=SimpleNamespace(ws_url="ws://test"))
    monkeypatch.setattr(certification_helpers, "health", lost)
    with pytest.raises(AssertionError) as failure:
        await asyncio.wait_for(publisher_ready(session, "TEST"), 1)
    assert failure.value.args == (body,)
    assert cancelled.is_set()


@pytest.mark.parametrize("operation", ["log", "read", "gather"])
async def test_spawner_dependent_wait_reports_loss_and_drains_its_work(monkeypatch, operation):
    entered = asyncio.Event()
    cancelled = []
    body = {"error": "no spawner is connected", "result": {"spawner": False}}

    async def health(url):
        if entered.is_set():
            return HTTPStatus.SERVICE_UNAVAILABLE, body
        return HTTPStatus.OK, {"result": {"spawner": True}}

    async def read():
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(True)

    async def logs():
        return await read()

    if operation == "log":
        work = until(logs, bool, SAFETY_TIMEOUT_S, "the publisher's hello")
    elif operation == "read":
        work = asyncio.wait_for(read(), SAFETY_TIMEOUT_S)
    else:
        work = asyncio.gather(read(), read())
    monkeypatch.setattr(certification_helpers, "health", health)
    with pytest.raises(AssertionError) as failure:
        await asyncio.wait_for(certification_helpers.with_chart_service("ws://test", work), 3)
    assert failure.value.args == (body,)
    assert len(cancelled) == (2 if operation == "gather" else 1)


async def test_fresh_publisher_selection_excludes_the_history_symbols(monkeypatch):
    listing = [
        SimpleNamespace(
            name=symbol, trade_mode=mirror.SYMBOL_TRADE_MODE_FULL, path=f"Stocks\\{symbol}"
        )
        for symbol in ("HISTORY", *HISTORY_SYMBOLS, "OTHER")
    ]
    monkeypatch.setattr(
        hub_certification, "ask", AsyncMock(return_value=SimpleNamespace(result=listing))
    )
    monkeypatch.setattr(hub_certification, "SYMBOL", "SPAWNER")
    control = SimpleNamespace(
        history_symbol="HISTORY",
        observations=AsyncMock(return_value=[]),
        logs=AsyncMock(return_value=""),
    )
    assert await hub_certification.symbols_for(object(), 1, control) == ["OTHER"]


@pytest.mark.parametrize("missing", ["acknowledgement", "hello"])
async def test_a_fresh_publisher_waits_for_its_open_and_hello_after_history(
    monkeypatch, missing, healthy_chart_service
):
    observed = asyncio.Event()
    acknowledgement = "INFO the spawner opened the publisher chart of OTHER"
    hello = "INFO publisher EA for OTHER connected: test-peer"
    log = "\n".join(
        [
            hello if missing == "acknowledgement" else acknowledgement,
        ]
    )

    async def logs(since):
        observed.set()
        return log

    session = SimpleNamespace(
        deferring=AsyncMock(return_value=SimpleNamespace(result=SimpleNamespace(first_tick=1))),
        subscribe=AsyncMock(),
    )
    control = SimpleNamespace(
        history_symbol=COLD_READ_SYMBOL,
        container="owned-test",
        logs=logs,
    )
    monkeypatch.setattr(hub_certification, "symbols_for", AsyncMock(return_value=["OTHER"]))
    monkeypatch.setattr(hub_certification, "unsubscribe", AsyncMock())
    pending = asyncio.create_task(
        hub_certification.fresh_publisher_after_history_read((session, object()), control)
    )
    try:
        await asyncio.wait_for(observed.wait(), SAFETY_TIMEOUT_S)
        assert not pending.done()
        log += "\n" + (acknowledgement if missing == "acknowledgement" else hello)
        assert await asyncio.wait_for(pending, SAFETY_TIMEOUT_S) is None
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


async def test_log_follower_is_closed_with_its_fixture(monkeypatch):
    reader = asyncio.StreamReader()
    reader.feed_data(b"hub event\n")
    process = SimpleNamespace(
        stdout=reader, returncode=None, terminate=MagicMock(), wait=AsyncMock(return_value=0)
    )
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    control = object.__new__(Throwaway)
    control.runtime = "runtime"
    control.container = "owned-test"
    control.log_file = None
    async with control.follow_logs(123) as stream:
        assert await stream.readline() == b"hub event\n"
        process.terminate.assert_not_called()
    process.terminate.assert_called_once_with()
    process.wait.assert_awaited_once_with()
    assert spawn.call_args.args == (
        "runtime",
        "logs",
        "--follow",
        "--timestamps",
        "--since",
        "123",
        "owned-test",
    )


async def test_file_log_follower_waits_for_a_complete_new_record_and_closes(tmp_path, monkeypatch):
    line = b"2026-11-21T00:00:01+00:00 stderr F chart close pending: history TEST\n"
    path = tmp_path / "container.log"
    path.write_bytes(b"2026-11-20T00:00:00+00:00 stderr F old record\n" + line[:30])
    wrong = asyncio.StreamReader()
    wrong.feed_data(b"runtime log arrived late\n")
    process = SimpleNamespace(
        stdout=wrong, returncode=None, terminate=MagicMock(), wait=AsyncMock(return_value=0)
    )
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    control = object.__new__(Throwaway)
    control.runtime = "runtime"
    control.container = "owned-test"
    control.log_file = path
    since = datetime(2026, 11, 21, tzinfo=UTC).timestamp()
    async with control.follow_logs(since) as stream:
        pending = asyncio.create_task(stream.readline())
        await asyncio.sleep(0)
        with path.open("ab") as file:
            file.write(line[30:])
        assert await asyncio.wait_for(pending, 1) == line
    with pytest.raises(ValueError, match="closed file"):
        await stream.readline()


async def test_container_logs_keep_hub_stderr_with_terminal_stdout(monkeypatch):
    process = SimpleNamespace(
        communicate=AsyncMock(return_value=(b"terminal line\nhub line\n", None)),
        returncode=0,
    )
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    control = object.__new__(Throwaway)
    control.runtime = "runtime"
    control.container = "owned-test"

    assert await control.logs(123) == "terminal line\nhub line\n"
    assert spawn.call_args.kwargs["stderr"] is asyncio.subprocess.STDOUT
    assert spawn.call_args.args == (
        "runtime",
        "logs",
        "--timestamps",
        "--since",
        "123",
        "owned-test",
    )


def test_journal_boundary_uses_event_time_after_subscription_acknowledgement():
    delivered = "2026-11-20T05:54:27.067377+10:00 experts: AA\t0\t"
    log = "\n".join(
        [
            f"{delivered}19:54:26.{millis}\tticks (OLD,M1)\tticks: closed the publisher chart"
            for millis in ("470", "500", "531")
        ]
        + [f"{delivered}19:54:26.655\tticks (FRESH,M1)\tticks: opened the publisher chart"]
    )
    acknowledged = datetime(2026, 11, 19, 19, 54, 26, 541000, tzinfo=UTC).timestamp()
    assert journal_after(log, acknowledged) == [log.splitlines()[-1]]


def test_delayed_journal_delivery_across_midnight_keeps_the_previous_day():
    line = (
        "2026-11-20T00:00:01+00:00 experts: AA\t0\t23:59:59.999\t"
        "ticks (SYMBOL,M1)\tticks: closed the publisher chart"
    )
    assert (
        journal_event_time(line)
        == datetime(2026, 11, 19, 23, 59, 59, 999000, tzinfo=UTC).timestamp()
    )


@pytest.mark.parametrize("history_first", [False, True])
async def test_open_order_waits_for_its_boundary_and_ignores_previous_case_opens(
    monkeypatch, history_first
):
    publisher = "FRESH"
    queued = "\n".join(f"chart open sent: history {symbol}" for symbol in HISTORY_SYMBOLS)
    sent = f"{queued}\nchart open sent: publisher {publisher}"
    stale = f"ticks: opened the history chart of '{HISTORY_SYMBOLS[0]}'"
    opens = [
        f"ticks: opened the publisher chart of '{publisher}'",
        *(f"ticks: opened the history chart of '{symbol}'" for symbol in HISTORY_SYMBOLS),
    ]
    if history_first:
        opens[0], opens[1] = opens[1], opens[0]
    completed = "\n".join([sent, stale, "chart probe: log boundary boundary-token", *opens])
    control = SimpleNamespace(
        command=AsyncMock(return_value=SimpleNamespace(token="boundary-token")),
        logs=AsyncMock(side_effect=[queued, sent, stale, completed]),
        resume_terminal=AsyncMock(),
    )
    session = SimpleNamespace(request=AsyncMock(), subscribe=AsyncMock())
    session.request.side_effect = spawner_open_order.NoPublisher("chart requested", 0, 1)
    monkeypatch.setattr(spawner_open_order, "symbols_for", AsyncMock(return_value=[publisher]))
    unsubscribe = AsyncMock()
    monkeypatch.setattr(spawner_open_order, "unsubscribe", unsubscribe)

    async def served(_url, awaitable):
        return await awaitable

    monkeypatch.setattr(spawner_open_order, "with_chart_service", served)
    scenario = session, None, control, "ws://unused"
    if history_first:
        with pytest.raises(AssertionError):
            await spawner_open_order.test_publisher_open_precedes_queued_history_opens(scenario)
    else:
        await spawner_open_order.test_publisher_open_precedes_queued_history_opens(scenario)
    control.command.assert_awaited_once_with(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
    control.resume_terminal.assert_awaited_once()
    assert control.logs.await_count == 4
    unsubscribe.assert_awaited_once_with(session, [publisher])


def test_acknowledged_backlog_uses_caught_up_event_times_and_excludes_later_requests():
    log = "\n".join(
        [
            "2026-11-19T19:54:26.100Z INFO: the publisher chart of FIRST "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:26.100Z INFO: the publisher chart of SECOND "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:26.600Z INFO: the publisher chart of LATE "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:27Z experts: AA\t0\t19:54:26.531\t"
            "ticks (FIRST,M1)\tticks: closed the publisher chart of 'FIRST'",
            "2026-11-19T19:54:27Z experts: AA\t0\t19:54:26.700\t"
            "ticks (SECOND,M1)\tticks: closed the publisher chart of 'SECOND'",
        ]
    )
    acknowledged = datetime(2026, 11, 19, 19, 54, 26, 541000, tzinfo=UTC).timestamp()
    requested, waiting = close_backlog(
        log, ["FIRST", "SECOND", "LATE"], acknowledged_at=acknowledged
    )
    assert requested == {(ChartRole.PUBLISHER, "FIRST"), (ChartRole.PUBLISHER, "SECOND")}
    assert waiting == {(ChartRole.PUBLISHER, "SECOND")}


def test_retained_closes_include_renewals_and_expire_at_the_owning_bound():
    log = "\n".join(
        [
            "2026-11-19T19:54:26Z INFO: the publisher chart of FIRST "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:49Z WARNING: the publisher chart of RENEWED neither closed nor was "
            "kept within 30 s: closing it again",
            "2026-11-19T19:54:49Z INFO: publisher EA for LEFT "
            "left its chart out of use: closing it",
            "2026-11-19T19:54:00Z INFO: the publisher chart of OLD out of use for 2 s: closing it",
        ]
    )
    now = datetime(2026, 11, 19, 19, 54, 50, tzinfo=UTC).timestamp()
    assert retained_publisher_closes(log, now, 30) == {"FIRST", "RENEWED", "LEFT"}


def test_close_backlog_does_not_treat_a_renewal_as_a_new_idle_close():
    log = (
        "2026-11-19T19:54:49Z WARNING: the publisher chart of RETAINED neither closed nor "
        "was kept within 30 s: closing it again"
    )
    assert close_backlog(log, ["RETAINED"]) == (set(), set())


async def test_a_held_report_completes_with_a_retained_replacement_publisher():
    log = (
        "2026-01-01T00:00:00Z INFO: the spawner keeps the publisher chart of HELD open: "
        "1 positions, 0 pending orders\n"
        "2026-01-01T00:00:00Z experts: AA\t0\t00:00:00.000\t"
        "ticks (SPAWNER,M1)\tticks: 'HELD' stays in Market Watch: "
        "1 open positions, 0 pending orders"
    )

    async def command(operation, symbol):
        if operation is ProbeCommand.FIND_PUBLISHER:
            return SimpleNamespace(chart=42)
        raise AssertionError("the reported held symbol's replacement must not be closed again")

    control = SimpleNamespace(
        logs=AsyncMock(return_value=log),
        command=command,
        caught_up_log=AsyncMock(return_value=log),
    )
    await hub_certification.held_symbol_report(control, "HELD", 0)


async def test_a_held_report_forwarded_one_read_late_never_closes_its_replacement():
    control = object.__new__(Throwaway)
    forwarded = False
    closes_after_report = []
    report = (
        "ticks: 'HELD' stays in Market Watch: 1 open positions, 0 pending orders\n"
        "chart probe: log boundary held-boundary"
    )

    async def logs(since):
        nonlocal forwarded
        if not forwarded:
            forwarded = True
            return ""
        return report

    async def command(operation, symbol):
        if operation is ProbeCommand.FIND_PUBLISHER:
            return SimpleNamespace(chart=43)
        elif operation is ProbeCommand.LOG_BOUNDARY:
            return SimpleNamespace(token="held-boundary")
        else:
            assert operation is ProbeCommand.CLOSE_SYMBOL
            closes_after_report.append(43)

    control.logs = logs
    control.command = command
    control.observations = AsyncMock(return_value=[])
    await hub_certification.held_symbol_report(control, "HELD", 0)
    assert closes_after_report == []


async def test_a_held_report_waits_for_the_probe_closed_chart_to_disappear():
    listing_read = asyncio.Event()
    gone = asyncio.Event()
    closed = False
    report = ""
    added = SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=41, symbol="HELD")
    replacement = SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=42, symbol="HELD")

    async def logs(since):
        return report

    async def command(operation, symbol):
        nonlocal closed
        if operation is ProbeCommand.FIND_PUBLISHER:
            return SimpleNamespace(chart=41)
        assert operation is ProbeCommand.CLOSE_SYMBOL
        assert not closed, "the chart must disappear before another close"
        closed = True

    async def observations():
        nonlocal report
        listing_read.set()
        await gone.wait()
        report = "ticks: 'HELD' stays in Market Watch: 1 open positions, 0 pending orders"
        return [added, SimpleNamespace(event=ProbeEvent.CHART_GONE, chart=41), replacement]

    control = SimpleNamespace(
        logs=logs, command=command, observations=observations, caught_up_log=logs
    )
    pending = asyncio.create_task(hub_certification.held_symbol_report(control, "HELD", 0))
    try:
        await asyncio.wait_for(listing_read.wait(), SAFETY_TIMEOUT_S)
        assert closed
        assert not pending.done()
        gone.set()
        await asyncio.wait_for(pending, SAFETY_TIMEOUT_S)
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


def test_log_time_refuses_a_timestamp_without_its_timezone():
    with pytest.raises(ValueError, match="timestamp has no timezone"):
        container_log_time("2026-11-19T19:54:26 INFO: a hub event")


async def test_a_closed_terminal_trade_session_is_a_normal_candidate_refusal():
    control = object.__new__(Throwaway)
    control.command = AsyncMock(return_value=SimpleNamespace(token="session"))
    control.observations = AsyncMock(
        return_value=[SimpleNamespace(token="session", event=ProbeEvent.TRADE_CLOSED)]
    )
    assert await control.trade_session_open("SYMBOL") is False
    control.command.assert_awaited_once_with(ProbeCommand.TRADE_SESSION, "SYMBOL")


async def test_first_tick_probe_keeps_native_time_and_error_facts(monkeypatch, probe_control):
    control = probe_control
    control.container = "owned-test"
    control.control_file = "/probe/commands.tsv"
    control.probe_file = "/probe/rows.tsv"
    monkeypatch.setattr("certification.time.monotonic_ns", lambda: 42)
    rows = (
        "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
        "\tvalue\tlast_error\tchart_count\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
        "0\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
        "1\tFIRST_TICK\tTEST\t0\t0\t0\t0\t0\t42\t1700463480123\t4403\t0\t0\t0\t0\t0\t0\t0\n"
        "2\tSTORE_FIRST\tTEST\t0\t0\t0\t0\t0\t42\t1700438400\t0\t0\t0\t0\t0\t0\t0\t0\n"
        "3\tFRAME_FIRST\tTEST\t0\t0\t0\t0\t0\t42\t1700463480\t0\t0\t0\t0\t0\t0\t0\t0\n"
        "4\tACK\tTEST\t0\t0\t0\t0\t0\t42\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    )
    start = "".join(rows.splitlines(keepends=True)[:2])
    control.run = AsyncMock(
        side_effect=[probe_reply(rows), probe_reply(rows), f"{len(rows)}\n{json.dumps(start)}\n"]
    )
    facts = await control.first_tick("TEST", from_msc=1700438400000)
    assert facts == {
        "from_msc": 1700438400000,
        "first_tick_msc": 1700463480123,
        "store_first": 1700438400,
        "frame_first": 1700463480,
        "last_error": 4403,
    }
    assert control.run.call_args_list[0].kwargs["input_text"] == "42\t9\tTEST\t1700438400000\n"


async def test_a_failed_stray_reports_its_native_error_and_chart_count(probe_control):
    control = probe_control
    control.container = "owned-test"
    control.probe_file = "/probe/rows.tsv"
    control.run = AsyncMock(
        return_value=probe_reply(
            "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
            "\tvalue\tlast_error\tchart_count"
            "\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
            "0\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
            "1\tFAILED\tTEST\t0\t0\t0\t0\t0\t42\t0\t4101\t99\t0\t0\t0\t0\t0\t0\n"
        )
    )
    with pytest.raises(AssertionError, match="last_error=4101, chart_count=99"):
        await control.observations()


async def test_a_probe_failure_fails_only_the_scenario_it_was_written_in(probe_control):
    opening = (
        "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
        "\tvalue\tlast_error\tchart_count\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
        "0\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    )
    failed = "1\tFAILED\tTEST\t0\t0\t0\t0\t0\t42\t0\t4105\t99\t0\t0\t0\t0\t0\t0\n"
    sample = "2\tCHART_SAMPLE\t\t0\t0\t0\t0\t0\t\t0\t0\t3\t0\t0\t0\t0\t0\t0\n"

    def appended(written, rows):
        return f"{len((written + rows).encode())}\n{json.dumps(opening)}\n{rows}"

    probe_control.run = AsyncMock(return_value=probe_reply(opening + failed))
    with pytest.raises(AssertionError, match="terminal probe failed"):
        await probe_control.observations()
    probe_control.run.return_value = appended(opening + failed, "")
    await probe_control.begin_scenario()
    probe_control.run.return_value = appended(opening + failed, sample)
    rows = await probe_control.observations()
    assert [row.event for row in rows] == [
        ProbeEvent.START,
        ProbeEvent.FAILED,
        ProbeEvent.CHART_SAMPLE,
    ]
    probe_control.run.return_value = appended(opening + failed + sample, failed)
    with pytest.raises(AssertionError, match="terminal probe failed"):
        await probe_control.observations()


async def test_a_stray_open_sends_the_probe_its_wait_for_a_4102_chart(probe_control):
    rows = (
        "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
        "\tvalue\tlast_error\tchart_count\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
        "0\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    )
    submitted = []

    async def container(*arguments, input_text=None, combine_output=False):
        nonlocal rows
        if input_text is not None:
            token, operation, symbol, argument = input_text.rstrip("\n").split("\t")
            submitted.append((ProbeCommand(int(operation)), symbol, int(argument)))
            rows += f"1\tACK\t{symbol}\t7\t0\t0\t0\t0\t{token}\t0\t4102\t99\t0\t0\t0\t0\t0\t0\n"
            return ""
        return probe_reply(rows)

    probe_control.run = container
    acknowledged = await probe_control.command(ProbeCommand.OPEN_STRAY, "TEST")
    assert submitted == [(ProbeCommand.OPEN_STRAY, "TEST", SAFETY_TIMEOUT_S)]
    assert acknowledged.chart == 7


async def test_same_symbol_backlog_is_held_until_the_fresh_open_is_acknowledged(
    monkeypatch, healthy_chart_service
):
    old = [f"OLD{i}" for i in range(15)]
    created = SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=42, symbol="FRESH")
    gone = SimpleNamespace(event=ProbeEvent.CHART_GONE, chart=42, symbol="FRESH")
    closes = [
        SimpleNamespace(event=ProbeEvent.CHART_GONE, chart=100 + i, symbol=s)
        for i, s in enumerate(old)
    ]
    rows = []
    resumed = []
    requested = "\n".join(
        f"2026-12-04T00:00:00Z INFO: the publisher chart of {s} out of use for 10 s: closing it"
        for s in old
    )
    finished = (
        requested
        + "\n"
        + "\n".join(
            ["ticks: opened the publisher chart of 'FRESH'"]
            + [f"ticks: closed the publisher chart of '{s}'" for s in old]
            + ["publisher EA for FRESH connected:"]
            + ["ticks: chart 42 reads as 'FRESH'", "ticks: closed chart 42 of 'FRESH'"]
        )
    )

    async def command(operation, symbol, *, pause_terminal=False):
        rows.append(created)
        return created

    async def resume():
        resumed.append(True)
        rows.extend([*closes, gone])

    control = SimpleNamespace(
        command=command,
        observations=AsyncMock(side_effect=lambda: list(rows)),
        logs=AsyncMock(side_effect=lambda _: finished if resumed else requested),
        caught_up_log=AsyncMock(return_value=finished),
        resume_terminal=resume,
    )
    session = SimpleNamespace(subscribe=AsyncMock())
    monkeypatch.setattr(hub_certification, "symbols_for", AsyncMock(return_value=[*old, "FRESH"]))
    monkeypatch.setattr(hub_certification, "subscribe", AsyncMock())
    monkeypatch.setattr(hub_certification, "unsubscribe", AsyncMock())
    monkeypatch.setattr(hub_certification, "journal_after", lambda log, _: log.splitlines())
    await hub_certification.test_fifteen_closes_do_not_delay_a_fresh_open(
        (session, object()), control, True
    )
    assert resumed, "the paused terminal was left stopped"
    assert created.chart not in listed_charts(rows)
    assert {row.symbol for row in rows if row.event is ProbeEvent.CHART_GONE} == {*old, "FRESH"}


@pytest.mark.parametrize("case", ["cold-read", "history-open", "first-tick"])
async def test_a_history_case_refuses_a_symbol_outside_the_history_pair(monkeypatch, case):
    session = SimpleNamespace(deferring=AsyncMock(), request=AsyncMock())
    control = SimpleNamespace(history_symbol="USDJPY.a", run=AsyncMock())
    monkeypatch.setenv("MT5_CERT_FIRST_TICK_SYMBOL", "USDJPY.a")
    monkeypatch.setenv("MT5_CERT_FIRST_TICK_FROM_MSC", "1")
    if case == "cold-read":
        reading = history_busy.cold_symbol(session, control, "USDJPY.a")
    elif case == "history-open":
        reading = hub_certification.fresh_publisher_after_history_read((session, object()), control)
    else:
        reading = first_tick.the_stores_first_tick_matches_the_native_read(
            (session, object()), control
        )
    with pytest.raises(AssertionError, match="reads history only on ACX.MAD, ARM.NAS.a"):
        await reading
    session.deferring.assert_not_awaited()
    session.request.assert_not_awaited()
    control.run.assert_not_awaited()


@pytest.mark.parametrize(
    ("duplicated", "accepted"),
    [("AAL.LSE", False), ("FRESH.LSE", True)],
    ids=["established", "fresh"],
)
async def test_the_reload_tolerates_a_duplicate_only_of_the_fresh_publisher(
    monkeypatch, duplicated, accepted, healthy_chart_service
):
    held = ["AAL.LSE", *(f"OLD{index}.LSE" for index in range(1, 30))]
    system = {1: "EURUSD.a", 2: "GBPUSD.a", 3: "USDJPY.a"}
    charts = {**system, **{100 + index: symbol for index, symbol in enumerate(held)}}
    established = [
        SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=c, symbol=s) for c, s in charts.items()
    ]
    reloaded = [
        *established,
        SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=200, symbol="FRESH.LSE"),
        SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=201, symbol=duplicated),
        SimpleNamespace(event=ProbeEvent.CHART_GONE, chart=201, symbol=duplicated),
        SimpleNamespace(event=ProbeEvent.CHART_SAMPLE, chart=0, symbol=""),
    ]
    delivered = datetime.now(UTC) + timedelta(hours=1)

    def journal(symbol, message):
        return (
            f"{delivered.isoformat()} experts: AA\t0\t{delivered:%H:%M:%S.%f}"[:-3]
            + f"\tticks ({symbol},M1)\tticks: {message}"
        )

    log = "\n".join(
        [
            journal("EURUSD.a", "ticks EA initializing as the spawner"),
            *(
                line
                for chart, symbol in charts.items()
                if chart != 1
                for line in (
                    journal(symbol, f"chart {chart} reads as '{symbol}'"),
                    journal(
                        symbol, f"chart {chart} identified as the publisher chart of '{symbol}'"
                    ),
                )
            ),
            "INFO publisher EA for FRESH.LSE connected: 1",
            f"WARNING refusing a second publisher EA for {duplicated} from 2",
            journal(
                duplicated, f"another EA serves the publisher of '{duplicated}'; closing this chart"
            ),
        ]
    )
    phase = {"rows": established}

    async def command(*args):
        phase["rows"] = reloaded
        return SimpleNamespace(chart=1, microseconds=0)

    async def observations():
        return phase["rows"]

    control = SimpleNamespace(
        command=command, observations=observations, logs=AsyncMock(return_value=log)
    )
    session = SimpleNamespace(
        subscribe=AsyncMock(), unsubscribe=AsyncMock(), _config=SimpleNamespace(ws_url="ws://test")
    )
    monkeypatch.setattr(
        hub_certification, "symbols_for", AsyncMock(return_value=[*held, "FRESH.LSE", "SPARE"])
    )
    monkeypatch.setattr(spawner_live, "restart_probe", AsyncMock())
    monkeypatch.setattr(spawner_live, "publisher_ready", AsyncMock())
    monkeypatch.setattr(hub_certification, "publisher_ready", AsyncMock())
    reload_case = spawner_live.test_reload_identifies_each_chart_without_duplicate_opens(
        (session, None, control, None)
    )
    if accepted:
        await reload_case
    else:
        with pytest.raises(AssertionError):
            await reload_case


async def test_account_pacing_unbounded_symbol_read_reports_spawner_loss(monkeypatch):
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    body = {"error": "no spawner is connected", "result": {"spawner": False}}

    async def health(url):
        if entered.is_set():
            return HTTPStatus.SERVICE_UNAVAILABLE, body
        return HTTPStatus.OK, {"result": {"spawner": True}}

    async def deferring(call, **arguments):
        assert call is calls.Call.SYMBOL_INFO
        assert arguments == {"symbol": account_pacing.SYMBOL}
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    session = SimpleNamespace(subscribe=AsyncMock(), deferring=deferring)
    monkeypatch.setattr(certification_helpers, "health", health)
    with pytest.raises(AssertionError) as failure:
        await asyncio.wait_for(
            account_pacing.test_account_pacing_keeps_account_fill_and_order_intents_independent(
                (session, None, None, "ws://test")
            ),
            3,
        )
    assert failure.value.args == (body,)
    assert entered.is_set() and cancelled.is_set()


async def test_account_pacing_refuses_one_part_before_b_reads_or_trades(
    monkeypatch, healthy_chart_service
):
    async def read(call, **arguments):
        if call is calls.Call.SYMBOL_INFO:
            return SimpleNamespace(result=SimpleNamespace())
        elif call is calls.Call.POSITIONS_GET:
            return SimpleNamespace(result=())
        raise AssertionError(call)

    @asynccontextmanager
    async def one_part(*args, **arguments):
        assert arguments["date_from"] == 0
        assert arguments["date_to"] > int(datetime.now(UTC).timestamp())
        yield object(), SimpleNamespace(last=True)

    session = SimpleNamespace(
        subscribe=AsyncMock(),
        unsubscribe=AsyncMock(),
        deferring=AsyncMock(side_effect=read),
        submit=AsyncMock(),
    )
    monkeypatch.setattr(account_pacing, "held_part", one_part)
    with pytest.raises(AssertionError, match="requires multipart deal history"):
        await account_pacing.account_pacing((session, object(), object(), "ws://unused"))
    session.submit.assert_not_awaited()


async def test_a_synchronous_held_order_refusal_never_waits_for_a_verdict(monkeypatch):
    symbol = "HELD"
    monkeypatch.setattr(hub_certification, "symbols_for", AsyncMock(return_value=[symbol]))
    monkeypatch.setattr(hub_certification, "subscribe", AsyncMock())
    monkeypatch.setattr(hub_certification, "unsubscribe", AsyncMock())

    async def ask(session, call, **arguments):
        if call is calls.Call.ACCOUNT_INFO:
            return SimpleNamespace(result=SimpleNamespace(trade_allowed=True))
        elif call is calls.Call.SYMBOL_INFO:
            return SimpleNamespace(result=SimpleNamespace(volume_min=0.01))
        elif call is calls.Call.POSITIONS_GET:
            return SimpleNamespace(result=[])
        raise AssertionError(call)

    monkeypatch.setattr(hub_certification, "ask", ask)
    session = SimpleNamespace(
        subscribe=AsyncMock(),
        submit=AsyncMock(
            return_value=SimpleNamespace(
                result=[SimpleNamespace(result={"retcode": mirror.TRADE_RETCODE_PRICE_OFF})]
            )
        ),
    )
    owner = SimpleNamespace(first=AsyncMock())
    control = SimpleNamespace(
        trade_session_open=AsyncMock(return_value=True),
        command=AsyncMock(return_value=SimpleNamespace(chart=1)),
    )
    with pytest.raises(AssertionError):
        await hub_certification.test_a_held_symbol_is_reported_once_and_kept(
            (session, owner), control
        )
    owner.first.assert_not_awaited()


async def test_a_bracket_entry_refused_without_a_quote_fails_before_waiting_for_a_verdict():
    info = SimpleNamespace(name="EURUSD", volume_min=0.01)
    row = binary.CommandResult(
        request={},
        result={"retcode": mirror.TRADE_RETCODE_PRICE_OFF, "request_id": 0},
        error=4756,
    )
    session = SimpleNamespace(submit=AsyncMock(return_value=SimpleNamespace(result=(row,))))
    owner = SimpleNamespace(
        first=AsyncMock(side_effect=AssertionError("an unsent entry has no verdict"))
    )

    with pytest.raises(AssertionError, match=r"10021.*4756"):
        await execution_live._opened(session, owner, info)

    owner.first.assert_not_awaited()


async def test_bracket_preparation_passes_over_a_full_but_unquoted_symbol(
    monkeypatch, healthy_chart_service
):
    now = 1_800_000_000
    monkeypatch.setattr(execution_live.time, "time", lambda: now)
    listing = [
        SimpleNamespace(
            name=name,
            trade_mode=mirror.SYMBOL_TRADE_MODE_FULL,
            currency_base=base,
            currency_margin=base,
            currency_profit="USD",
            volume_min=0.01,
            filling_mode=FillCapability.IOC,
        )
        for name, base in (("AAAUSD", "AAA"), ("EURUSD", "EUR"))
    ]
    quotes = {
        "AAAUSD": SimpleNamespace(time=0, bid=0.0, ask=0.0),
        "EURUSD": SimpleNamespace(time=now, bid=1.0, ask=1.1),
    }

    async def deferring(call, **arguments):
        if call is calls.Call.SYMBOLS_GET:
            return SimpleNamespace(result=listing)
        assert call is calls.Call.SYMBOL_INFO_TICK
        return SimpleNamespace(result=quotes[arguments["symbol"]])

    session = SimpleNamespace(
        deferring=deferring,
        subscribe=AsyncMock(),
        _config=SimpleNamespace(ws_url="ws://test"),
    )
    control = SimpleNamespace(
        history_symbol="HISTORY",
        observations=AsyncMock(return_value=[]),
        logs=AsyncMock(return_value=""),
    )

    info = await execution_live._scenario_symbol(session, control)

    assert info.name == "EURUSD"
    session.subscribe.assert_any_await(Subscription(Stream.TICKS, "EURUSD"))
    session.subscribe.assert_any_await(Subscription(Stream.TRADE_TRANSACTIONS))


@pytest.mark.parametrize("kind", [binary.ErrorKind.SYNCING, binary.ErrorKind.NOT_READY])
async def test_empty_custom_history_requires_its_own_fresh_syncing_answer(
    monkeypatch, healthy_chart_service, kind
):
    started = asyncio.Event()
    release = asyncio.Event()
    delivered = asyncio.Event()
    cancelled = asyncio.Event()
    frames = [
        binary.Busy(1, history_busy.CALL_BUSY_S),
        binary.Answer(
            1, 0, True, 0, error=binary.AnswerError(binary.ErrorKind.SYNCING, "earlier", 1000)
        ),
    ]
    handed = [0.0, 0.0]

    async def deferring(call, **arguments):
        try:
            assert call is calls.Call.RANGES
            assert arguments["symbol"].startswith("CP")
            started.set()
            await release.wait()
            frames.append(
                binary.Answer(2, 0, True, 0, error=binary.AnswerError(kind, "empty", 1000))
            )
            handed.append(1.0)
            delivered.set()
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    async def observe(read, accepts, seconds, description):
        await started.wait()
        assert not accepts(await read()), "an earlier answer satisfied the empty-symbol check"
        release.set()
        await delivered.wait()
        answers = await read()
        assert accepts(answers), "a fresh SYNCING answer was not observed"
        return answers

    session = SimpleNamespace(
        _config=SimpleNamespace(ws_url="ws://test"),
        received=SimpleNamespace(frames=frames, handed=handed),
        deferring=deferring,
    )
    control = SimpleNamespace(
        command=AsyncMock(return_value=SimpleNamespace(token="empty")),
        observations=AsyncMock(
            return_value=[
                SimpleNamespace(token="empty", event=event, value=0)
                for event in (ProbeEvent.SERVER_FIRST, ProbeEvent.STORE_FIRST)
            ]
        ),
    )
    monkeypatch.setattr(history_busy, "cold_symbol", AsyncMock(return_value=COLD_READ_SYMBOL))
    monkeypatch.setattr(
        history_busy,
        "synced",
        AsyncMock(return_value=SimpleNamespace(result=SimpleNamespace(first_tick=1))),
    )
    monkeypatch.setattr(history_busy, "until", observe)
    if kind is binary.ErrorKind.SYNCING:
        await history_busy.a_cold_measurement_answers_with_bounded_busy(session, control)
    else:
        with pytest.raises(AssertionError, match="a fresh SYNCING answer was not observed"):
            await history_busy.a_cold_measurement_answers_with_bounded_busy(session, control)
    assert control.command.call_args.args[0] is ProbeCommand.CREATE_EMPTY_HISTORY
    assert cancelled.is_set()
