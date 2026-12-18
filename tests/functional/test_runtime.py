import asyncio
import importlib.util
import json
import os
import signal
import subprocess
import sys
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from functional.certify import SETTLE_SECONDS
from functional.runtime import PERMISSIONS, SERVER_SELECTED, Runtime
from functional.settings import Redactor


@pytest.mark.parametrize("save_fails", [False, True])
def test_recipe_containers_save_redacted_logs_before_removal(monkeypatch, tmp_path, save_fails):
    from functional.__main__ import Job

    owner = Runtime(lambda text: text.replace("private", "[redacted]"))
    owner.containers = ["main", "capped"]
    job = Job({}, owner, "image", "stem", tmp_path, {}, tmp_path / "unused", ())
    events = []
    monkeypatch.setattr(owner, "stop", lambda name: events.append(("stop", name)))

    def logs(name):
        events.append(("logs", name))
        if save_fails and name == "main":
            raise RuntimeError("cannot save main")
        return f"{name}: private\n"

    monkeypatch.setattr(owner, "logs", logs)
    monkeypatch.setattr(owner, "command", lambda *args: events.append(("remove", args[-1])))
    if save_fails:
        with pytest.raises(RuntimeError, match="main"):
            job.cleanup([])
        assert owner.containers == ["main"]
        assert not (tmp_path / "containers/main.log").exists()
    else:
        job.cleanup([])
        assert owner.containers == []
        assert (tmp_path / "containers/main.log").read_text() == "main: [redacted]\n"
        assert events.index(("logs", "main")) < events.index(("remove", "main"))
    assert (tmp_path / "containers/capped.log").read_text() == "capped: [redacted]\n"
    assert events.index(("logs", "capped")) < events.index(("remove", "capped"))


async def test_setup_wait_cancels_its_read_when_chart_service_is_lost(monkeypatch):
    from functional import __main__ as functional

    owner = Runtime(str)
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    body = {"result": {"spawner": False}, "error": "spawner lost"}

    async def read(call, **arguments):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    def health(port):
        if entered.is_set():
            raise RuntimeError(f"chart service lost: {body}")

    monkeypatch.setattr(owner, "chart_service", health)
    session = SimpleNamespace(deferring=read, disconnect=AsyncMock())
    monkeypatch.setattr(functional, "connected", AsyncMock(return_value=session))
    with pytest.raises(RuntimeError, match="spawner lost"):
        await functional.prime(owner, 9000, "SYMBOL")
    assert cancelled.is_set()
    session.disconnect.assert_awaited_once()


async def test_setup_budget_expiry_names_the_stage_and_cancels_its_read(monkeypatch):
    owner = Runtime(str)
    cancelled = asyncio.Event()

    async def read():
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    monkeypatch.setattr(owner, "chart_service", lambda port: None)
    with pytest.raises(TimeoutError, match="history prime exceeded its setup budget"):
        await owner.waiting(9000, read(), "history prime", seconds=0.01)
    assert cancelled.is_set()


async def test_setup_wait_returns_the_exact_answer_without_a_polling_precondition(monkeypatch):
    owner = Runtime(str)
    monkeypatch.setattr(owner, "chart_service", lambda port: None)
    expected = object()

    async def read():
        return expected

    assert await owner.waiting(9000, read(), "history prime") is expected


@pytest.mark.parametrize("lost_health", [False, True])
def test_a_preparation_process_ends_on_its_budget_or_lost_chart_service(monkeypatch, lost_health):
    owner = Runtime(str)
    monkeypatch.setattr(owner, "remaining", lambda seconds: 60 if lost_health else 0.01)

    def health(port):
        raise RuntimeError("chart service lost: spawner disconnected")

    monkeypatch.setattr(owner, "chart_service", health)
    failure = RuntimeError if lost_health else TimeoutError
    message = "spawner disconnected" if lost_health else "category work budget"
    with pytest.raises(failure, match=message):
        owner.stream(
            [sys.executable, "-c", "import threading; threading.Event().wait()"],
            health_port=9000 if lost_health else None,
        )


def test_an_expired_pytest_completes_the_full_settle_teardown_before_any_kill(
    monkeypatch, tmp_path
):
    ready = tmp_path / "ready"
    closed = tmp_path / "teardown"
    settled = tmp_path / "settled"
    case = tmp_path / "test_expiry.py"
    case.write_text(
        "import threading\n"
        "import time\n"
        "from pathlib import Path\n"
        "import pytest\n"
        "@pytest.fixture\n"
        "def owned_terminal():\n"
        "    try:\n"
        "        yield\n"
        "    finally:\n"
        "        started = time.monotonic()\n"
        f"        time.sleep({SETTLE_SECONDS!r})\n"
        f"        Path({str(settled)!r}).write_text(str(time.monotonic() - started))\n"
        f"        Path({str(closed)!r}).write_text('flat\\nlogs\\nremoved\\n')\n"
        "def test_running_case(owned_terminal):\n"
        f"    Path({str(ready)!r}).touch()\n"
        "    threading.Event().wait()\n"
    )
    popen = subprocess.Popen
    signals = []

    def start(*args, **kwargs):
        process = popen(*args, **kwargs)
        send_signal = process.send_signal

        def signal_process(sig):
            signals.append(sig)
            send_signal(sig)

        monkeypatch.setattr(process, "send_signal", signal_process)
        return process

    monkeypatch.setattr("functional.runtime.subprocess.Popen", start)
    owner = Runtime(str)
    monkeypatch.setattr(owner, "remaining", lambda seconds: 1)
    monkeypatch.setattr(
        "functional.runtime.time", SimpleNamespace(monotonic=lambda: 2 if ready.exists() else 0)
    )
    with pytest.raises(TimeoutError, match="category work budget"):
        owner.stream(
            [sys.executable, "-m", "pytest", "-q", "-c", "/dev/null", str(case)],
            env={**os.environ, "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"},
        )
    assert closed.read_text().splitlines() == ["flat", "logs", "removed"]
    assert float(settled.read_text()) >= SETTLE_SECONDS
    assert signals == [signal.SIGINT]


@pytest.mark.parametrize("save_fails", [False, True])
def test_exit_capture_saves_all_remaining_container_logs(monkeypatch, tmp_path, save_fails):
    from functional import __main__ as functional

    owner = Runtime(lambda text: text.replace("private", "[redacted]"))
    monkeypatch.setattr(owner, "command", lambda *args: "main\nnative\n")

    def logs(name):
        if save_fails and name == "main":
            raise RuntimeError("log unavailable")
        return name + ": private\n"

    monkeypatch.setattr(owner, "logs", logs)
    monkeypatch.setattr(functional, "Runtime", lambda redact: owner)
    monkeypatch.setattr(functional, "load", lambda path: {})
    monkeypatch.setattr(functional, "Redactor", lambda values: owner.redact)
    monkeypatch.setattr(
        sys, "argv", ["functional", "logs", str(tmp_path), "--env-file", "unused-settings"]
    )
    if save_fails:
        with pytest.raises(RuntimeError, match="main"):
            functional.main()
    else:
        functional.main()
        assert (tmp_path / "containers/main.log").read_text() == "main: [redacted]\n"
    assert (tmp_path / "containers/native.log").read_text() == "native: [redacted]\n"


@pytest.fixture(
    params=[None, RuntimeError, subprocess.TimeoutExpired], ids=["stopped", "missing", "timeout"]
)
def stop_failure(request):
    if request.param is RuntimeError:
        return RuntimeError("container never started")
    if request.param is subprocess.TimeoutExpired:
        return subprocess.TimeoutExpired("podman stop", 210)
    return None


@pytest.mark.parametrize("save_fails", [False, True])
def test_burst_log_is_saved_before_removal(monkeypatch, tmp_path, save_fails, stop_failure):
    from functional import execution_burst

    runtime = Runtime(lambda text: text)
    events = []
    removed_images = []
    monkeypatch.setattr(execution_burst, "ROOT", tmp_path)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr(execution_burst, "load", lambda path: {"MT5_SERVER": "test-server"})
    monkeypatch.setattr(execution_burst, "write", lambda *args: None)
    monkeypatch.setattr(execution_burst, "Redactor", lambda values: runtime.redact)
    monkeypatch.setattr(execution_burst, "Runtime", lambda redactor: runtime)
    monkeypatch.setattr(execution_burst.shutil, "which", lambda program: program)
    monkeypatch.setattr(runtime, "stream", lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, "authorized", lambda *args: None)
    monkeypatch.setattr(runtime, "healthy", lambda *args: None)
    monkeypatch.setattr(runtime, "permissions", lambda *args: None)

    def boot(image, name, env_file, **kwargs):
        runtime.containers.append(name)
        return 9000

    def command(*arguments, **kwargs):
        if arguments[1] == "inspect":
            return json.dumps({"RestartCount": 0, "State": {"Running": True}})
        if arguments[1] in ("stop", "rm"):
            events.append(arguments[1])
        if arguments[1] == "stop" and stop_failure is not None:
            raise stop_failure
        if arguments[1] == "rm":
            assert arguments[2:4] == ("-f", "-v")
        if arguments[1:3] == ("image", "rm"):
            removed_images.extend(arguments[3:])
        return ""

    def logs(name):
        events.append("save")
        if save_fails:
            raise RuntimeError("container log read failed")
        return "final burst container log\n"

    monkeypatch.setattr(runtime, "boot", boot)
    monkeypatch.setattr(runtime, "command", command)
    monkeypatch.setattr(runtime, "logs", logs)
    monkeypatch.setattr(
        execution_burst,
        "Burst",
        lambda owner, name, *args, **kwargs: SimpleNamespace(logs=lambda: owner.logs(name)),
    )
    monkeypatch.setattr(execution_burst, "measured", AsyncMock(return_value=True))
    monkeypatch.setattr(sys, "argv", ["burst", "--nodes", "1", "--symbols", "1", "--rounds", "1"])
    if stop_failure is not None:
        with pytest.raises(type(stop_failure)) as raised:
            execution_burst.main()
        assert raised.value is stop_failure
        assert runtime.containers == []
        assert events == ["stop", "save", "stop", "rm"]
        assert len(removed_images) == 1
    elif save_fails:
        with pytest.raises(RuntimeError, match="mt5-burst-.*stopped container kept"):
            execution_burst.main()
        assert len(runtime.containers) == 1
        assert events == ["stop", "save"]
    else:
        execution_burst.main()
        assert runtime.containers == []
        assert events == ["stop", "save", "stop", "rm"]
        assert next((tmp_path / "scripts").glob("*/container.log")).read_text() == (
            "final burst container log\n"
        )


def test_burst_keeps_unconfirmed_exposure_for_the_operator(
    monkeypatch, tmp_path, capsys, stop_failure
):
    from functional import execution_burst

    runtime = MagicMock()
    runtime.program = "podman"
    runtime.containers = []
    runtime.redact.side_effect = lambda text: text
    runtime.stop.side_effect = stop_failure
    monkeypatch.setattr(execution_burst, "ROOT", tmp_path)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr(execution_burst, "load", lambda path: {"MT5_SERVER": "test-server"})
    monkeypatch.setattr(execution_burst, "write", lambda *args: None)
    monkeypatch.setattr(execution_burst, "Redactor", lambda values: runtime.redact)
    monkeypatch.setattr(execution_burst, "Runtime", lambda redactor: runtime)
    monkeypatch.setattr(execution_burst.shutil, "which", lambda program: program)

    def boot(image, name, env_file, **kwargs):
        runtime.containers.append(name)
        return 9000

    runtime.boot.side_effect = boot
    monkeypatch.setattr(
        execution_burst,
        "Burst",
        lambda *args, **kwargs: SimpleNamespace(logs=lambda: "final exposure container log\n"),
    )
    monkeypatch.setattr(
        execution_burst, "measured", AsyncMock(side_effect=RuntimeError("burst interrupted"))
    )
    monkeypatch.setattr(execution_burst, "cleaned", AsyncMock(return_value=False))
    monkeypatch.setattr(execution_burst, "print_decisive", lambda burst: None)
    monkeypatch.setattr(sys, "argv", ["burst", "--nodes", "1", "--symbols", "1", "--rounds", "1"])
    if stop_failure is None:
        with pytest.raises(SystemExit) as raised:
            execution_burst.main()
        assert raised.value.code == 1
    else:
        with pytest.raises(type(stop_failure)) as raised:
            execution_burst.main()
        assert raised.value is stop_failure
    assert len(runtime.containers) == 1
    name = runtime.containers[0]
    runtime.stop.assert_called_once_with(name)
    runtime.cleanup.assert_not_called()
    runtime.command.assert_not_called()
    assert next((tmp_path / "scripts").glob("*/container.log")).read_text() == (
        "final exposure container log\n"
    )
    assert (
        f"The login may hold the test's exposure: {name} and its logs are kept "
        "for the operator; run nothing further on the login."
    ) in capsys.readouterr().out


@pytest.mark.parametrize("save_fails", [False, True])
def test_terminal_log_is_saved_before_removal(monkeypatch, tmp_path, save_fails, stop_failure):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / "tests/live"))
    spec = importlib.util.spec_from_file_location(
        "runtime_live_fixtures", root / "tests/live/conftest.py"
    )
    fixtures = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixtures)
    monkeypatch.setenv("MT5_IMAGE_TEST", "test-image")
    monkeypatch.setenv("MT5_FUNCTIONAL_ENV_FILE", "unused-settings")
    monkeypatch.setattr(fixtures, "load", lambda path: {"MT5_SERVER": "test-server"})
    monkeypatch.setattr(fixtures, "write", lambda path, values: path.touch())
    runtime = Runtime(MagicMock(side_effect=lambda text: text))
    monkeypatch.setattr(fixtures, "Redactor", lambda values: runtime.redact)
    events = []
    removed_networks = []
    tearing_down = False

    def command(*arguments, **kwargs):
        if arguments[1] == "port":
            return "127.0.0.1:9000\n"
        if arguments[1] == "inspect":
            return json.dumps({"RestartCount": 0, "State": {"Running": True}})
        if arguments[1] in ("stop", "rm"):
            events.append(arguments[1])
        if arguments[1] == "stop" and tearing_down and stop_failure is not None:
            raise stop_failure
        if arguments[1] == "rm":
            assert arguments[2:4] == ("-f", "-v")
        if arguments[1:3] == ("network", "rm"):
            removed_networks.append(arguments[3])
        return ""

    monkeypatch.setattr(runtime, "command", command)
    monkeypatch.setattr(fixtures, "Runtime", lambda redactor: runtime)
    monkeypatch.setattr(runtime, "authorized", lambda *args: None)
    monkeypatch.setattr(runtime, "healthy", lambda *args: None)
    monkeypatch.setattr(fixtures, "confirm_flat", AsyncMock())
    monkeypatch.setattr(fixtures, "Throwaway", lambda: SimpleNamespace(probe_file="/probe"))
    monkeypatch.setattr(
        fixtures, "read_health", lambda url: (HTTPStatus.OK, {"result": {"spawner": True}})
    )

    def save_logs(arguments, *, stdout, stderr, check):
        events.append("save")
        if save_fails:
            raise subprocess.CalledProcessError(1, arguments)
        stdout.write("final container log\n")

    monkeypatch.setattr(fixtures.subprocess, "run", save_logs)
    terminal = fixtures.shared_spawner_terminal(tmp_path)
    terminal.__enter__()
    name = runtime.containers[0]
    events.clear()
    tearing_down = True
    if save_fails:
        with pytest.raises(RuntimeError, match=name):
            terminal.__exit__(None, None, None)
        assert events == ["stop", "save"]
        assert runtime.containers == [name]
        assert removed_networks == []
    elif stop_failure is not None:
        with pytest.raises(type(stop_failure)) as raised:
            terminal.__exit__(None, None, None)
        assert raised.value is stop_failure
        assert events == ["stop", "save", "stop", "rm"]
        assert runtime.containers == []
        assert removed_networks == [name + "-network", name + "-control"]
    else:
        terminal.__exit__(None, None, None)
        assert events == ["stop", "save", "stop", "rm"]
        assert runtime.containers == []
        assert (tmp_path / "terminal-hub.log").read_text() == "final container log\n"


class Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *_arguments):
        pass


@pytest.fixture
def runtime(monkeypatch):
    owner = Runtime(lambda text: text)
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        "functional.runtime.time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    monkeypatch.setattr(
        owner,
        "command",
        lambda *args, **kwargs: json.dumps(
            {"RestartCount": 0, "State": {"Running": True, "StartedAt": "current"}}
        ),
    )
    monkeypatch.setattr(owner, "logs", lambda name, **kwargs: SERVER_SELECTED)
    monkeypatch.setattr("functional.runtime.urllib.request.urlopen", lambda *a, **kw: Response())
    return owner


def test_health_requires_both_http_200_and_the_requested_server_check(runtime, monkeypatch):
    runtime.healthy("owned", 9000, seconds=1)
    monkeypatch.setattr(runtime, "logs", lambda name, **kwargs: "hub started")
    with pytest.raises(RuntimeError, match="requested server check"):
        runtime.healthy("owned", 9000, seconds=1)


@pytest.mark.parametrize("suffix", ["", " through Access Server"])
def test_authorized_checks_the_raw_terminal_server_before_redaction(
    runtime, monkeypatch, capsys, suffix
):
    runtime.redact = Redactor(
        {"MT5_LOGIN": "12345678", "MT5_PASSWORD": "private", "MT5_SERVER": "Example-Demo"}
    )
    reads = []

    def logs(name, **kwargs):
        reads.append((name, kwargs))
        return f"terminal: Network\t'12345678': authorized on Example-Demo{suffix}\n"

    monkeypatch.setattr(runtime, "logs", logs)
    runtime.authorized("owned", "Example-Demo", seconds=1)
    assert reads == [("owned", {"since": "current"})]
    assert capsys.readouterr().out == "owned: terminal authorized on [redacted]\n"


def test_authorized_fails_immediately_naming_actual_and_configured_servers(runtime, monkeypatch):
    monkeypatch.setattr(
        runtime,
        "logs",
        lambda name, **kwargs: (
            "terminal: Network '12345678': authorized on Other-Demo through Access Server\n"
        ),
    )

    def sleep(_seconds):
        pytest.fail("a mismatching authorization must fail without waiting")

    monkeypatch.setattr("functional.runtime.time.sleep", sleep)
    with pytest.raises(
        RuntimeError,
        match="owned: terminal authorized on 'Other-Demo'; configured MT5_SERVER is 'Example-Demo'",
    ):
        runtime.authorized("owned", "Example-Demo", seconds=1)


def test_authorized_fails_at_the_bound_without_a_terminal_authorization(runtime, monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        "functional.runtime.time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    monkeypatch.setattr(
        runtime,
        "logs",
        lambda name, **kwargs: (
            "mt5: the Login server dropdown selected the requested trade server\n"
            "terminal: Network '12345678': authorization failed\n"
        ),
    )
    with pytest.raises(
        RuntimeError,
        match="owned: no terminal Network authorized line within 3 s.*'Example-Demo'",
    ):
        runtime.authorized("owned", "Example-Demo", seconds=3)
    assert clock.now == 3


def test_authentication_rejection_is_reported_at_the_health_bound(runtime, monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        "functional.runtime.time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    monkeypatch.setattr(
        "functional.runtime.urllib.request.urlopen",
        lambda *a, **kw: (_ for _ in ()).throw(ConnectionRefusedError()),
    )
    monkeypatch.setattr(runtime, "logs", lambda name, **kwargs: "mt5: authorization failed")
    with pytest.raises(RuntimeError, match="owned.*authorization failed"):
        runtime.healthy("owned", 9000, seconds=1)


def test_boot_reuses_the_existing_history_cache(runtime, monkeypatch, tmp_path):
    def podman(*arguments, **kwargs):
        if arguments[1:3] == ("volume", "create") and "--ignore" not in arguments:
            raise RuntimeError("volume already exists")
        if arguments[1] == "port":
            return "127.0.0.1:12345\n"
        return ""

    monkeypatch.setattr(runtime, "command", podman)
    assert runtime.boot("image", "owned", tmp_path / ".env", volume="history-cache") == 12345


def test_boot_uses_the_production_restart_policy(runtime, monkeypatch, tmp_path):
    sent = []

    def command(*arguments, **kwargs):
        sent.append(arguments)
        return "127.0.0.1:12345" if arguments[1] == "port" else ""

    monkeypatch.setattr(runtime, "command", command)
    runtime.boot("image", "owned", tmp_path / ".env")
    run = next(arguments for arguments in sent if arguments[1] == "run")
    assert run[run.index("--restart") + 1] == "unless-stopped"


def test_health_waits_through_restarts_and_reports_each_one(runtime, monkeypatch, capsys):
    clock = SimpleNamespace(now=0.0)
    states = iter(
        (
            {"RestartCount": 0, "State": {"Running": False, "StartedAt": "first"}},
            {"RestartCount": 2, "State": {"Running": True, "StartedAt": "third"}},
        )
    )
    monkeypatch.setattr(runtime, "command", lambda *args, **kwargs: json.dumps(next(states)))
    monkeypatch.setattr(
        "functional.runtime.time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    monkeypatch.setattr(runtime, "logs", lambda name, **kwargs: SERVER_SELECTED)

    runtime.healthy("owned", 9000, seconds=5)

    printed = capsys.readouterr().out
    assert "owned: restart 1" in printed
    assert "owned: restart 2" in printed
    assert clock.now < 5


def test_never_healthy_names_the_container_and_last_startup_line(runtime, monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        "functional.runtime.time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    monkeypatch.setattr(
        runtime,
        "command",
        lambda *args, **kwargs: json.dumps(
            {"RestartCount": 1, "State": {"Running": False, "StartedAt": "second"}}
        ),
    )
    monkeypatch.setattr(
        runtime, "logs", lambda name, **kwargs: "mt5: launching\nmt5: startup probe failed\n"
    )

    with pytest.raises(RuntimeError, match="owned.*startup probe failed"):
        runtime.healthy("owned", 9000, seconds=3)

    assert clock.now == 3


def test_health_reads_only_the_current_startup(runtime, monkeypatch):
    monkeypatch.setattr(
        runtime,
        "command",
        lambda *args, **kwargs: json.dumps(
            {"RestartCount": 1, "State": {"Running": True, "StartedAt": "current-start"}}
        ),
    )
    inspected = []

    def logs(name, **kwargs):
        inspected.append(kwargs)
        return SERVER_SELECTED if kwargs.get("since") == "current-start" else "stale boot"

    monkeypatch.setattr(runtime, "logs", logs)
    runtime.healthy("owned", 9000, seconds=1)
    assert inspected == [{"since": "current-start"}]


def test_startup_logs_include_stderr_and_are_limited_to_the_current_start(monkeypatch):
    commands = []

    def run(arguments, **kwargs):
        commands.append(arguments)
        return SimpleNamespace(returncode=0, stdout="mt5: launching\n", stderr="mt5: failed\n")

    monkeypatch.setattr("functional.runtime.subprocess.run", run)
    runtime = Runtime(lambda text: text)
    assert runtime.logs("owned", since="current-start") == "mt5: launching\nmt5: failed\n"
    assert commands == [("podman", "logs", "--since", "current-start", "owned")]


def test_native_true_permission_flags_are_required(runtime, monkeypatch, capsys):
    monkeypatch.setattr(runtime, "logs", lambda name, **kwargs: f"experts: native {PERMISSIONS}")
    runtime.permissions("owned", seconds=1)
    assert capsys.readouterr().out.strip() == f"experts: {PERMISSIONS}"


def test_a_false_native_permission_is_reported_and_never_certified(runtime, monkeypatch):
    clock = iter((0.0, 0.0, 2.0))
    monkeypatch.setattr(
        "functional.runtime.time",
        SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda seconds: None),
    )
    monkeypatch.setattr(
        runtime,
        "logs",
        lambda name, **kwargs: "experts: native trading allowed: terminal=false, expert=true",
    )
    with pytest.raises(RuntimeError, match="terminal=false, expert=true"):
        runtime.permissions("owned", seconds=1)
