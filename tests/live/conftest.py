"""The one owned spawner terminal every spawner live case of a run shares."""

import asyncio
import os
import subprocess
import uuid
from pathlib import Path

import pytest
from certification import COLD_READ_SYMBOL, Throwaway

from functional.__main__ import confirm_flat
from functional.runtime import Runtime
from functional.settings import Redactor, load, write

ROOT = Path(__file__).resolve().parents[2]
TERMINAL = "/home/mt5/.wine/drive_c/Program Files/MetaTrader 5"
COMMON = "/home/mt5/.wine/drive_c/users/mt5/AppData/Roaming/MetaQuotes/Terminal/Common/Files"


@pytest.fixture(scope="session")
def spawner_terminal(tmp_path_factory):
    image = os.environ.get("MT5_IMAGE_TEST")
    private = os.environ.get("MT5_FUNCTIONAL_ENV_FILE")
    if image is None or private is None:
        pytest.skip("functional certification supplies the native probe image and settings")
    directory = tmp_path_factory.mktemp("spawner-terminal")
    values = load(Path(private))
    runtime = Runtime(Redactor(values))
    name = "mt5-spawner-terminal-" + uuid.uuid4().hex[:12]
    settings = directory / "private.env"
    write(settings, {**values, "MT5_CHART_IDLE_SECONDS": "10"})
    port = None
    control = None
    try:
        port = runtime.boot(image, name, settings)
        runtime.authorized(name, values["MT5_SERVER"])
        runtime.healthy(name, port)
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
        network = runtime.command(
            "podman", "inspect", "--format", "{{.HostConfig.NetworkMode}}", name
        ).strip()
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
                    try:
                        asyncio.run(confirm_flat(runtime, port))
                    finally:
                        with (directory / "terminal-hub.log").open("w") as output:
                            subprocess.run(
                                ["podman", "logs", name],
                                stdout=output,
                                stderr=subprocess.STDOUT,
                                check=True,
                            )
        finally:
            try:
                runtime.cleanup()
            finally:
                settings.unlink()
