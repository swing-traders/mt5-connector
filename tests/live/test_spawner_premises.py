"""Native chart-listing and cold monthly tick measurements on one owned terminal."""

import asyncio
import json
import os
import time
import uuid
from dataclasses import asdict
from pathlib import Path

import pytest
from certification import (
    SYNCED_S,
    ProbeCommand,
    ProbeEvent,
    Throwaway,
    listed_charts,
    synced,
    until,
)
from test_history_busy import cold_symbol
from test_hub_certification import symbols_for, unsubscribe
from test_hub_live import DAY_S, Owner, Stamped, ask, connected

from functional.__main__ import confirm_flat
from functional.runtime import Runtime
from functional.settings import Redactor, load, write
from mt5connector.wire import calls, mirror
from mt5connector.wire.push_wire import Stream, Subscription

ROOT = Path(__file__).resolve().parents[2]
TERMINAL = "/home/mt5/.wine/drive_c/Program Files/MetaTrader 5"
COMMON = "/home/mt5/.wine/drive_c/users/mt5/AppData/Roaming/MetaQuotes/Terminal/Common/Files"


@pytest.fixture(scope="module")
def premise_terminal(tmp_path_factory):
    image = os.environ.get("MT5_IMAGE_TEST")
    private = os.environ.get("MT5_FUNCTIONAL_ENV_FILE")
    if image is None or private is None:
        pytest.skip("functional certification supplies the native probe image and settings")
    directory = tmp_path_factory.mktemp("spawner-premises")
    values = load(Path(private))
    runtime = Runtime(Redactor(values))
    name = "mt5-spawner-premises-" + uuid.uuid4().hex[:12]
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
                "MT5_CERT_RESYNC_SYMBOL": "",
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
                        (directory / "probe.tsv").write_text(
                            runtime.command(
                                "podman",
                                "exec",
                                name,
                                "python3",
                                "-c",
                                "import pathlib,sys; print(pathlib.Path(sys.argv[1]).read_text())",
                                control.probe_file,
                            )
                        )
                finally:
                    (directory / "terminal-hub.log").write_text(runtime.logs(name))
                    asyncio.run(confirm_flat(runtime, port))
        finally:
            try:
                runtime.cleanup()
            finally:
                settings.unlink()


async def test_chart_listing_premise_at_99_charts(premise_terminal):
    url, control = premise_terminal
    session = await connected(Owner(), url)
    holders = []
    publishers = []
    try:
        assert len(listed_charts(await control.observations())) == 3
        names = await symbols_for(session, None, control)
        listing = (await ask(session, calls.Call.SYMBOLS_GET)).result
        chart_symbols = set(listed_charts(await control.observations()).values())
        cold = [
            row.name
            for row in listing
            if row.name not in chart_symbols
            and row.trade_mode == mirror.SYMBOL_TRADE_MODE_FULL
            and row.trade_calc_mode
            in (mirror.SYMBOL_CALC_MODE_FOREX, mirror.SYMBOL_CALC_MODE_FOREX_NO_LEVERAGE)
        ]
        assert cold, "the busy-chart control requires an uncharted forex symbol"
        loading_symbol = cold[0]
        unused = [name for name in names if name != loading_symbol]
        held = [loading_symbol, *unused[:46]]
        assert len(held) == 47, "the chart-listing premise requires 47 unused chart pairs"
        assert len(unused) >= 47, "the chart-listing premise requires one extra publisher"
        publishers = held
        for symbol in held:
            await synced(session, calls.Call.RANGES, symbol=symbol, source=calls.Source.TERMINAL)
        await asyncio.gather(*(synced(session, calls.Call.RANGES, symbol=s) for s in held))
        await asyncio.gather(
            *(session.subscribe(Subscription(Stream.TICKS, symbol)) for symbol in publishers)
        )

        async def hold_history(symbol):
            while True:
                await session.deferring(
                    calls.Call.RANGES, symbol=symbol, source=calls.Source.TERMINAL
                )
                await asyncio.sleep(control.idle_seconds / 3)

        holders = [asyncio.create_task(hold_history(symbol)) for symbol in held]

        def prepared(rows):
            for task in holders:
                if task.done():
                    task.result()
            charts = list(listed_charts(rows).values())
            return len(charts) == 97 and all(charts.count(symbol) == 2 for symbol in held)

        await until(control.observations, prepared, 1200, "47 publisher and history pairs")
        before = (await control.observations())[-1].microseconds
        await control.command(ProbeCommand.OPEN_STRAY, loading_symbol)
        publishers = [*held, unused[46]]
        await session.subscribe(Subscription(Stream.TICKS, unused[46]))
        now = int(time.time())
        loading = asyncio.create_task(
            session.deferring(
                calls.Call.COPY_RATES_RANGE,
                symbol=loading_symbol,
                timeframe=mirror.TIMEFRAME_M1,
                date_from=now - 2 * 365 * DAY_S,
                date_to=now,
                source=calls.Source.TERMINAL,
            )
        )
        holders.append(loading)
        samples = []

        def sampled(rows):
            samples[:] = [
                row
                for row in rows
                if row.event is ProbeEvent.CHART_SAMPLE
                and row.microseconds > before
                and row.chart_count == 99
            ]
            return bool(samples)

        try:
            await until(control.observations, sampled, 300, "a chart-ID sample at 99 charts")
        finally:
            evidence = [asdict(row) for row in samples]
            print(json.dumps({"chart_samples": evidence}), flush=True)
        assert samples, evidence
        assert all(row.walk_us <= 20_000 for row in samples), evidence
    finally:
        for task in holders:
            task.cancel()
        await asyncio.gather(*holders, return_exceptions=True)
        try:
            await unsubscribe(session, publishers)
        finally:
            await session.disconnect()


async def test_cold_first_tick_monthly_premise(premise_terminal):
    url, control = premise_terminal
    session = await connected(Owner(), url)
    try:
        session.received = Stamped()
        symbol = await cold_symbol(session, control)
        await control.command(ProbeCommand.SETTLE_STORE, symbol)
        ack = await control.command(ProbeCommand.FIRST_TICK_WINDOWS, symbol)
        rows = [row for row in await control.observations() if row.token == ack.token]
        windows = [row for row in rows if row.event is ProbeEvent.TICK_WINDOW]
        done = next(row for row in rows if row.event is ProbeEvent.TICK_WINDOWS_DONE)
        evidence = [asdict(row) for row in rows]
        print(json.dumps({"first_tick_windows": evidence}), flush=True)
        assert windows, evidence
        assert all(row.elapsed_us <= 10_000_000 for row in windows), evidence
        assert done.elapsed_us <= 60_000_000, evidence
        oracle = await until(
            lambda: control.first_tick(symbol, from_msc=1),
            lambda value: value["last_error"] == 0,
            SYNCED_S,
            "the settled whole-archive first tick",
        )
        print(json.dumps({"first_tick_oracle": oracle}), flush=True)
        assert oracle["last_error"] == 0, oracle
        assert done.value == oracle["first_tick_msc"] > 0, (evidence, oracle)
        assert done.value < (time.time() - 62 * DAY_S) * 1000, (evidence, oracle)
        assert not (await ask(session, calls.Call.POSITIONS_GET)).result
        assert not (await ask(session, calls.Call.ORDERS_GET)).result
    finally:
        await session.disconnect()
