"""The one owned spawner terminal every spawner live case of a run shares."""

import os
import subprocess
import uuid
from contextlib import contextmanager
from http import HTTPStatus
from pathlib import Path

import pytest
from certification import (
    COLD_READ_SYMBOL,
    Throwaway,
    chart_service,
    read_health,
    wait_chart_service,
    with_chart_service,
)

from functional.__main__ import confirm_flat
from functional.pytest_gate import pytest_configure as pytest_configure
from functional.runtime import BASES, Runtime, run_sync
from functional.settings import Redactor, load, write

ROOT = Path(__file__).resolve().parents[2]
TERMINAL = "/home/mt5/.wine/drive_c/Program Files/MetaTrader 5"
COMMON = "/home/mt5/.wine/drive_c/users/mt5/AppData/Roaming/MetaQuotes/Terminal/Common/Files"


@pytest.fixture(autouse=True)
def shared_terminal_flatten(request):
    if os.environ.get("MT5_FUNCTIONAL_SPAWNER_TERMINAL") == "1":
        request.getfixturevalue("spawner_terminal")


@pytest.fixture(scope="session")
def spawner_terminal(tmp_path_factory):
    with shared_spawner_terminal(tmp_path_factory.mktemp("spawner-terminal")) as terminal:
        yield terminal


@contextmanager
def shared_spawner_terminal(directory):
    image = os.environ.get("MT5_IMAGE_TEST")
    private = os.environ.get("MT5_FUNCTIONAL_ENV_FILE")
    if image is None or private is None:
        pytest.skip("functional certification supplies the native probe image and settings")
    values = load(Path(private))
    runtime = Runtime(Redactor(values))
    name = "mt5-spawner-terminal-" + uuid.uuid4().hex[:12]
    network = name + "-network"
    control_network = name + "-control"
    settings = directory / "private.env"
    write(
        settings,
        {
            **values,
            "MT5_CHART_IDLE_SECONDS": "10",
            "MT5_HUB_ORDER_TIMING": "1",
        },
    )
    port = None
    control = None
    networks = []
    logs_saved = False
    stop_failure = None
    try:
        runtime.command(
            "podman", "network", "create", "--opt", "no_default_route=1", control_network
        )
        networks.append(control_network)
        runtime.command("podman", "network", "create", network)
        networks.append(network)
        runtime.containers.append(name)
        runtime.command(
            "podman",
            "run",
            "-d",
            "--no-healthcheck",
            "--restart",
            "unless-stopped",
            "--network",
            control_network,
            "--name",
            name,
            "--env-file",
            str(settings),
            "-e",
            "MT5_MAX_BARS=100000000",
            "-p",
            "127.0.0.1::9000",
            "-v",
            BASES,
            "--stop-timeout",
            "190",
            image,
            timeout=120,
        )
        runtime.command("podman", "network", "connect", network, name)
        port = int(runtime.command("podman", "port", name, "9000/tcp").strip().rsplit(":", 1)[1])
        runtime.authorized(name, values["MT5_SERVER"])
        runtime.healthy(name, port)
        run_sync(confirm_flat(runtime, port))
        for source in (
            ROOT / "tests/live/chart_probe.mq5",
            ROOT / "tools/cert_chart_map.mq5",
        ):
            runtime.command("podman", "cp", str(source), f"{name}:/tmp/{source.name}")
        compile_code = (
            "import pathlib,shutil,subprocess; "
            "s=pathlib.Path('/home/mt5/.wine/drive_c/certprobe'); s.mkdir(); "
            "\nfor n in ('chart_probe','cert_chart_map'):\n"
            " shutil.copy('/tmp/'+n+'.mq5',s/(n+'.mq5'))\n"
            " subprocess.run(['wine',"
            + repr(TERMINAL + "/MetaEditor64.exe")
            + ",'/compile:C:\\\\certprobe\\\\'+n+'.mq5',"
            "'/log:C:\\\\certprobe\\\\'+n+'.log'])\n"
            " t=(s/(n+'.log')).read_text(encoding='utf-16'); print(t)\n"
            " assert 'Result: 0 errors, 0 warnings' in t\n"
        )
        compiled = runtime.command(
            "podman",
            "exec",
            "--env",
            "DISPLAY=:0",
            name,
            "python3",
            "-c",
            compile_code,
            timeout=600,
            combined=True,
        )
        print(runtime.redact(compiled), flush=True)
        for script in ("chart_probe", "cert_chart_map"):
            runtime.command(
                "podman",
                "exec",
                "--user",
                "root",
                name,
                "cp",
                f"/home/mt5/.wine/drive_c/certprobe/{script}.ex5",
                f"/opt/mt5-baked/terminal/MQL5/Scripts/{script}.ex5",
            )
        runtime.command("podman", "exec", "--user", "root", name, "sh", "/opt/mt5/order-timing.sh")
        runtime.stop(name)
        runtime.start(name)
        runtime.authorized(name, values["MT5_SERVER"])
        runtime.healthy(name, port)
        runtime.command(
            "podman", "cp", str(ROOT / "tools/probe_gui.py"), f"{name}:/tmp/probe_gui.py"
        )
        for script in ("cert_chart_map", "chart_probe"):
            output = runtime.command(
                "podman",
                "exec",
                "--env",
                "DISPLAY=:0",
                name,
                "wine",
                "C:\\Python\\python.exe",
                "Z:\\tmp\\probe_gui.py",
                script,
                timeout=120,
                combined=True,
            )
            print(runtime.redact(output), flush=True)
        with pytest.MonkeyPatch.context() as patch:
            for key, value in {
                "MT5_CERT_CONTAINER": name,
                "MT5_CERT_NETWORK": network,
                "MT5_CERT_PROBE_FILE": COMMON + "/connector-chart-probe.tsv",
                "MT5_CERT_IDLE_SECONDS": "10",
                "MT5_CERT_RESYNC_SYMBOL": COLD_READ_SYMBOL,
                "MT5_CERT_RUNTIME": "podman",
            }.items():
                patch.setenv(key, value)
            control = Throwaway()
            status, body = read_health(f"ws://127.0.0.1:{port}")
            assert status is HTTPStatus.OK and body["result"]["spawner"], body
            yield f"ws://127.0.0.1:{port}", control
    finally:
        try:
            if port is not None:
                try:
                    if control is not None:
                        probe = runtime.command(
                            "podman",
                            "exec",
                            name,
                            "python3",
                            "-c",
                            "import pathlib,sys; p=pathlib.Path(sys.argv[1]); "
                            "print(p.read_text() if p.exists() else '',end='')",
                            control.probe_file,
                        )
                        if probe:
                            (directory / "probe.tsv").write_text(probe)
                finally:
                    run_sync(confirm_flat(runtime, port))
        finally:
            try:
                try:
                    if name in runtime.containers:
                        try:
                            runtime.stop(name)
                        except (RuntimeError, subprocess.TimeoutExpired) as failure:
                            stop_failure = failure
                        try:
                            with (directory / "terminal-hub.log").open("w") as output:
                                subprocess.run(
                                    ["podman", "logs", name],
                                    stdout=output,
                                    stderr=subprocess.STDOUT,
                                    check=True,
                                )
                        except (OSError, subprocess.SubprocessError) as failure:
                            raise RuntimeError(
                                f"{name}: container log save failed; container kept"
                            ) from failure
                        else:
                            logs_saved = True
                finally:
                    if logs_saved:
                        try:
                            runtime.cleanup()
                        finally:
                            if stop_failure is not None:
                                raise stop_failure
            finally:
                try:
                    if not runtime.containers:
                        for created in reversed(networks):
                            runtime.command("podman", "network", "rm", created)
                finally:
                    try:
                        runtime.redact.directory(directory)
                    finally:
                        settings.unlink()


@pytest.fixture(autouse=True)
async def certification_terminal(request, monkeypatch):
    if os.environ.get("MT5_FUNCTIONAL") != "1" or request.module.__name__ not in {
        "test_hub_certification",
        "test_ea_scheduling",
        "test_history_busy",
        "test_execution_live",
        "test_account_pacing",
    }:
        yield
        return
    import test_ea_scheduling
    import test_hub_certification
    from certification import SAFETY_TIMEOUT_S, listed_charts, until

    url, control = request.getfixturevalue("spawner_terminal")
    monkeypatch.setattr(test_ea_scheduling, "HUB_URL", url)
    monkeypatch.setattr(test_hub_certification, "HUB_URL", url)
    monkeypatch.setattr(test_hub_certification, "connected", lambda owner: _connected(owner, url))
    await wait_chart_service(url)
    await control.begin_scenario()
    await with_chart_service(
        url,
        until(
            control.observations,
            lambda rows: len(listed_charts(rows)) == 3,
            SAFETY_TIMEOUT_S,
            "the preceding case's chart cleanup",
        ),
    )
    await chart_service(url)
    yield


async def _connected(owner, url):
    from test_hub_live import connected

    return await connected(owner, url)
