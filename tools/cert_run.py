"""Run one live certification case in an owned throwaway container."""

import argparse
import asyncio
import hashlib
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
import traceback
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from enum import StrEnum
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace

from cert_gate import wait_demo_gate

WT = Path(__file__).resolve().parents[1]
TOOLS = Path(__file__).resolve().parent
PYTHON = sys.executable
TERMINAL = "/home/mt5/.wine/drive_c/Program Files/MetaTrader 5"
BASES = TERMINAL + "/Bases"
COMMON = "/home/mt5/.wine/drive_c/users/mt5/AppData/Roaming/MetaQuotes/Terminal/Common/Files"
PROBE = COMMON + "/connector-chart-probe.tsv"
BASE = None
HEAD = ""
PREFIX = ""
REGISTRY = None


class AccountEnvironment(StrEnum):
    DEMO = "demo"
    LIVE = "live"


class Case(StrEnum):
    STARVATION = "starvation"
    CAPACITY = "capacity"
    CEILING = "ceiling"
    RESYNC = "resync"
    RESTART = "restart"
    FRESH = "fresh"
    STRAY = "stray"
    WATCH = "market-watch"
    HIDDEN = "hidden"
    RECONNECT = "reconnect"
    PAUSED = "paused"
    BAR = "bar"
    DEAL = "deal"
    HELD = "held"
    VERDICT_CONTROL = "verdict-no-reads-alone"
    VERDICT_COLD = "verdict-no-reads-cold-sibling"
    VERDICT_READS = "verdict-fifty-reads-alone"
    VERDICT_BOTH = "verdict-fifty-reads-cold-sibling"
    FIRST_TICK = "first-tick"


@dataclass(frozen=True)
class CaseSpec:
    node: str
    demo: bool = False
    probe: bool = True
    history: bool = False
    ceiling: bool = False
    restarts: bool = False


CASES = {
    Case.STARVATION: CaseSpec(
        "tests/live/test_ea_scheduling.py::"
        "test_99_charts_and_ten_fresh_subscriptions_keep_the_spawner_alive"
    ),
    Case.CAPACITY: CaseSpec(
        "tests/live/test_ea_scheduling.py::" "test_capacity_is_reported_without_losing_the_spawner"
    ),
    Case.CEILING: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_read_only_ceiling_86_publishers_15_idle_and_10_fresh",
        ceiling=True,
    ),
    Case.RESYNC: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_a_resyncs_own_teardown_does_not_hold_another_symbols_open"
    ),
    Case.RESTART: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_restart_loses_an_inflight_read_refuses_outage_and_replays_subscriptions",
        history=True,
        restarts=True,
    ),
    Case.FRESH: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_fifteen_closes_do_not_delay_a_fresh_open"
        "[fresh]"
    ),
    Case.STRAY: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_fifteen_closes_do_not_delay_a_fresh_open"
        "[same-symbol-stray]"
    ),
    Case.WATCH: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_market_watch_drops_a_symbol_only_after_its_chart_is_gone"
    ),
    Case.HIDDEN: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_hidden_conversion_symbols_stay_selected_through_a_cursor_round"
    ),
    Case.RECONNECT: CaseSpec(
        "tests/live/test_hub_certification.py::"
        "test_reconnect_readd_is_removed_after_its_readd_never_while_its_chart_is_listed"
    ),
    Case.PAUSED: CaseSpec(
        "tests/live/test_history_busy.py::"
        "test_a_paused_history_call_expires_at_its_own_busy_bound"
    ),
    Case.BAR: CaseSpec(
        "tests/live/test_hub_live.py::"
        "test_an_m1_bar_subscription_delivers_a_closed_bar_in_true_utc_within_two_minutes",
        probe=False,
    ),
    Case.DEAL: CaseSpec(
        "tests/live/test_hub_live.py::" "test_a_deal_read_by_its_ticket_answers_that_deal",
        probe=False,
    ),
    Case.HELD: CaseSpec(
        "tests/live/test_hub_certification.py::" "test_a_held_symbol_is_reported_once_and_kept",
        demo=True,
    ),
    Case.VERDICT_CONTROL: CaseSpec(
        "tests/live/test_ea_scheduling.py::"
        "test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict"
        "[no-reads-ahead-alone]",
        demo=True,
    ),
    Case.VERDICT_COLD: CaseSpec(
        "tests/live/test_ea_scheduling.py::"
        "test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict"
        "[no-reads-ahead-cold-sibling]",
        demo=True,
    ),
    Case.VERDICT_READS: CaseSpec(
        "tests/live/test_ea_scheduling.py::"
        "test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict"
        "[fifty-reads-alone]",
        demo=True,
    ),
    Case.VERDICT_BOTH: CaseSpec(
        "tests/live/test_ea_scheduling.py::"
        "test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict"
        "[fifty-reads-cold-sibling]",
        demo=True,
    ),
    Case.FIRST_TICK: CaseSpec(
        "tests/server/test_native_frame_criterion.py::"
        "test_a_frame_reaching_the_first_tick_minute_is_built"
    ),
}


def forbid_env(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        name = Path(os.fsdecode(args[0])).name
        if name == ".env" or name.startswith(".env."):
            raise PermissionError("certification forbids reading or loading any .env")


def run(args, *, env=None, check=True, timeout=300, input_text=None):
    result = subprocess.run(
        args,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        input=input_text,
    )
    if check and result.returncode:
        raise RuntimeError(f"{args[0]} {args[1]} exited {result.returncode}: {result.stderr}")
    return result


def pod(*args, **kwargs):
    return run(["podman", *args], **kwargs)


def save(path, value):
    path.write_text(json.dumps(value, indent=2, default=str))


def redact(text, secrets):
    for secret in secrets:
        if secret:
            text = text.replace(str(secret), "[redacted]")
    return text


def redact_artifacts(root, secrets):
    for path in root.rglob("*"):
        if path.is_file() and path.suffix in (".log", ".json", ".jsonl", ".xml", ".txt", ".tsv"):
            contents = path.read_text()
            cleaned = redact(contents, secrets)
            if cleaned != contents:
                path.write_text(cleaned)


def verify_checkout():
    actual = run(["git", "-C", str(WT), "rev-parse", "HEAD"]).stdout.strip()
    status = run(["git", "-C", str(WT), "status", "--short"]).stdout.strip()
    assert actual == HEAD, actual
    assert status == "", status


def account(name):
    result = run(
        [
            shutil.which("bun"),
            "--no-env-file",
            "-e",
            "const r=Bun.YAML.parse(await Bun.file(process.argv[1]).text());"
            "console.log(JSON.stringify(r[process.argv[2]]));",
            str(REGISTRY),
            name,
        ],
        check=False,
    )
    if result.returncode:
        raise ValueError("account registry could not be read")
    try:
        entry = json.loads(result.stdout)
    except json.JSONDecodeError:
        raise ValueError("account registry entry is invalid") from None
    if not isinstance(entry, dict) or not all(
        entry.get(key) for key in ("key", "secret", "server")
    ):
        raise ValueError("account registry entry is incomplete")
    value = SimpleNamespace(**entry)
    return value


class Server:
    def __init__(self, suffix, port, login, *, idle=None, capped=False):
        self.name = PREFIX + "-" + suffix
        self.volume = self.name + "-bases"
        self.network = self.name + "-network"
        self.port = port
        self.login = login
        self.root = BASE / suffix
        self.root.mkdir(mode=0o700)
        self.idle = idle
        self.capped = capped
        self.created = self.launched = self.network_created = False
        self.secrets = [str(login.key), login.secret, login.server]

    def start(self, symbol):
        assert pod("container", "exists", self.name, check=False).returncode == 1
        assert pod("volume", "exists", self.volume, check=False).returncode == 1
        assert pod("network", "exists", self.network, check=False).returncode == 1
        pod("volume", "create", self.volume)
        self.created = True
        pod("network", "create", self.network)
        self.network_created = True
        environment = dict(os.environ)
        environment.update(
            MT5_LOGIN=str(self.login.key),
            MT5_PASSWORD=self.login.secret,
            MT5_SERVER=self.login.server,
            MT5_SPAWNER_SYMBOL=symbol,
        )
        args = [
            "run",
            "-d",
            "--name",
            self.name,
            "--network",
            self.network,
            "--restart=no",
            "--log-driver=k8s-file",
            "--stop-timeout",
            "190",
            "-p",
            f"127.0.0.1:{self.port}:9000",
            "-v",
            f"{self.volume}:{BASES}",
        ]
        for key in ("MT5_LOGIN", "MT5_PASSWORD", "MT5_SERVER", "MT5_SPAWNER_SYMBOL"):
            args += ["--env", key]
        if self.idle is not None:
            args += ["--env", f"MT5_CHART_IDLE_SECONDS={self.idle}"]
        if self.capped:
            args += ["--env", "MT5_MAX_BARS=100000"]
        image = (BASE / "image.id").read_text().strip()
        pod(*args, image, env=environment)
        self.launched = True
        save(
            self.root / "image.json",
            {
                "head": HEAD,
                "image_id": image,
                "container": self.name,
                "volume": self.volume,
                "network": self.network,
                "port": self.port,
            },
        )
        self.healthy()

    def healthy(self):
        started = time.monotonic()
        deadline = started + 900
        while time.monotonic() < deadline:
            state = json.loads(pod("inspect", "--format", "{{json .State}}", self.name).stdout)
            if not state["Running"]:
                raise RuntimeError(
                    f"{self.name}: container exited with code {state['ExitCode']} "
                    "before health became 200"
                )
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{self.port}/health", timeout=5
                ) as reply:
                    body = json.load(reply)
                    if HTTPStatus(reply.status) is HTTPStatus.OK:
                        save(
                            self.root / "health.json",
                            {
                                "unix_s": time.time(),
                                "boot_wait_s": time.monotonic() - started,
                                "status": reply.status,
                                "body": body,
                            },
                        )
                        print("HEALTH", self.name, 200, flush=True)
                        return
            except (OSError, ValueError):
                pass
            time.sleep(2)
        raise TimeoutError(f"{self.name}: health did not become 200 within 900 s")

    def probe(self):
        pod("cp", str(WT / "tests/live/chart_probe.mq5"), self.name + ":/tmp/chart_probe.mq5")
        pod("cp", str(TOOLS / "cert_chart_map.mq5"), self.name + ":/tmp/cert_chart_map.mq5")
        code = (
            "import pathlib,shutil,subprocess; "
            "s=pathlib.Path('/home/mt5/.wine/drive_c/certprobe'); s.mkdir(exist_ok=True); "
            "\nfor n in ('chart_probe','cert_chart_map'):\n"
            " shutil.copy('/tmp/'+n+'.mq5',s/(n+'.mq5'))\n"
            " subprocess.run(['wine',"
            + repr(TERMINAL + "/MetaEditor64.exe")
            + ",'/compile:C:\\\\certprobe\\\\'+n+'.mq5',"
            "'/log:C:\\\\certprobe\\\\'+n+'.log'],timeout=180)\n"
            " t=(s/(n+'.log')).read_text(encoding='utf-16'); print(t)\n"
            " assert 'Result: 0 errors, 0 warnings' in t\n"
        )
        result = pod("exec", "--env", "DISPLAY=:0", self.name, "python3", "-c", code)
        (self.root / "probe-compile.log").write_text(result.stdout + result.stderr)
        for name in ("chart_probe", "cert_chart_map"):
            pod(
                "exec",
                "--user",
                "root",
                self.name,
                "cp",
                f"/home/mt5/.wine/drive_c/certprobe/{name}.ex5",
                f"/opt/mt5-baked/terminal/MQL5/Scripts/{name}.ex5",
            )
        pod("stop", "--time", "190", self.name)
        pod("start", self.name)
        self.healthy()
        pod("cp", str(TOOLS / "probe_gui.py"), self.name + ":/tmp/cert_probe_gui.py")
        for name in ("cert_chart_map", "chart_probe"):
            result = pod(
                "exec",
                "--env",
                "DISPLAY=:0",
                self.name,
                "wine",
                "C:\\Python\\python.exe",
                "Z:\\tmp\\cert_probe_gui.py",
                name,
                check=False,
            )
            (self.root / f"{name}-launch.log").write_text(
                redact(result.stdout + result.stderr, self.secrets)
            )
            assert result.returncode == 0, f"{name} launch failed; see its launch log"
        result = pod(
            "exec",
            self.name,
            "python3",
            "-c",
            "import pathlib,sys; print(pathlib.Path(sys.argv[1]).read_text())",
            COMMON + "/certification-chart-map.tsv",
        )
        (self.root / "probe-chart-map.tsv").write_text(result.stdout)
        print("PROBE_ON_MAPPED_SPAWNER", self.name, flush=True)

    def environment(self, symbol, *, probe=False, ceiling=False, resync_symbol=""):
        environment = dict(os.environ)
        environment.update(
            MT5_LIVE_HUB_URL=f"ws://127.0.0.1:{self.port}",
            MT5_LIVE_HUB_SYMBOL=symbol,
            PYTHONPATH=":".join(
                map(
                    str,
                    [
                        TOOLS,
                        WT / "packages/client",
                        WT / "packages/server",
                        WT / "tests/live",
                    ],
                )
            ),
            PYTEST_PLUGINS="cert_observer",
            RERUN_EVIDENCE=str(self.root),
            PYTHONUNBUFFERED="1",
            MT5_CERT_RUNTIME=shutil.which("podman"),
        )
        if probe:
            environment.update(
                MT5_CERT_CONTAINER=self.name,
                MT5_CERT_NETWORK=self.network,
                MT5_CERT_PROBE_FILE=PROBE,
                MT5_CERT_LOG_FILE=pod(
                    "inspect", "--format", "{{.HostConfig.LogConfig.Path}}", self.name
                ).stdout.strip(),
                MT5_CERT_IDLE_SECONDS=str(self.idle),
                MT5_CERT_RESYNC_SYMBOL=resync_symbol,
            )
        if ceiling:
            environment["MT5_CERT_CEILING"] = "1"
        return environment

    def pytest(self, label, targets, environment):
        verify_checkout()
        save(
            self.root / f"{label}-inputs.json",
            {
                "head": HEAD,
                "targets": targets,
                "sha256": {
                    str(path.relative_to(WT)): hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in sorted((WT / "tests/live").glob("*"))
                    if path.is_file() and path.suffix in (".py", ".mq5")
                },
            },
        )
        began = time.monotonic()
        print("PYTEST", self.name, label, "START", flush=True)
        with (self.root / f"{label}.log").open("w") as log:
            result = subprocess.run(
                [
                    PYTHON,
                    "-B",
                    "-m",
                    "pytest",
                    *targets,
                    "-vv",
                    "-rA",
                    "--durations=0",
                    "-p",
                    "no:cacheprovider",
                    "--junitxml",
                    str(self.root / f"{label}.xml"),
                    "--log-file",
                    str(self.root / f"{label}-debug.log"),
                    "--log-file-level=DEBUG",
                    "--log-file-format=%(asctime)s %(levelname)s %(name)s:%(lineno)d %(message)s",
                    "--capture=tee-sys",
                    "-o",
                    "junit_logging=all",
                ],
                cwd=WT,
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        elapsed = time.monotonic() - began
        save(
            self.root / f"{label}-result.json", {"exit_code": result.returncode, "seconds": elapsed}
        )
        redact_artifacts(self.root, self.secrets)
        print("PYTEST", self.name, label, "EXIT", result.returncode, "WALL", elapsed, flush=True)
        return result.returncode

    def close(self):
        try:
            if self.launched:
                logs = pod("logs", "--timestamps", self.name, check=False)
                (self.root / "container-before-stop.log").write_text(
                    redact(logs.stdout + logs.stderr, self.secrets)
                )
                probe = pod(
                    "exec",
                    self.name,
                    "python3",
                    "-c",
                    "import pathlib,sys; p=pathlib.Path(sys.argv[1]); "
                    "print(p.read_text() if p.exists() else 'PROBE_NOT_PRESENT')",
                    PROBE,
                    check=False,
                )
                (self.root / "probe-final.tsv").write_text(probe.stdout)
                pod("stop", "--time", "190", self.name, check=False)
                logs = pod("logs", "--timestamps", self.name, check=False)
                (self.root / "container-complete.log").write_text(
                    redact(logs.stdout + logs.stderr, self.secrets)
                )
                pod("rm", "--force", self.name)
            if self.created:
                pod("volume", "rm", self.volume)
            if self.network_created:
                pod("network", "rm", self.network)
        finally:
            facts = {
                "container_absent": pod("container", "exists", self.name, check=False).returncode
                == 1,
                "volume_absent": pod("volume", "exists", self.volume, check=False).returncode == 1,
                "network_absent": pod("network", "exists", self.network, check=False).returncode
                == 1,
            }
            save(self.root / "cleanup.json", facts)
            redact_artifacts(self.root, self.secrets)
            print("CLEANUP", self.name, json.dumps(facts), flush=True)
            assert all(facts.values()), facts


async def connect(server):
    from test_hub_live import Owner, connected

    owner = Owner()
    session = await connected(owner, f"ws://127.0.0.1:{server.port}")
    return session, owner


async def prepare_history(server, symbol):
    from mt5connector.wire import calls

    session, _ = await connect(server)
    try:
        mode = (await session.deferring(calls.Call.ACCOUNT_INFO)).result
        assert mode.trade_allowed is False, "read-only preparation requires investor mode"
        began = time.monotonic()
        ranges = await asyncio.wait_for(
            session.deferring(calls.Call.RANGES, symbol=symbol),
            4 * 3600,
        )
        save(
            server.root / "history-preparation.json",
            {
                "symbol": symbol,
                "seconds": time.monotonic() - began,
                "ranges": repr(ranges.result),
            },
        )
        print("HISTORY_PREPARED", server.name, time.monotonic() - began, flush=True)
    finally:
        await session.disconnect()


async def verify_demo_holdings(server, *, baseline=False):
    from test_hub_live import MAGIC, verdict_of

    from mt5connector.client.execution import SymbolFilling
    from mt5connector.wire import calls, mirror
    from mt5connector.wire.push_wire import Stream, Subscription

    session, owner = await connect(server)
    facts = {"baseline": baseline, "operations": []}
    try:
        account_info = (await session.deferring(calls.Call.ACCOUNT_INFO)).result
        assert account_info.trade_allowed is True, "demo certification needs a trading login"
        positions = (await session.deferring(calls.Call.POSITIONS_GET)).result
        orders = (await session.deferring(calls.Call.ORDERS_GET)).result
        ours = [row for row in positions if row.magic == MAGIC]
        resting = [row for row in orders if row.magic == MAGIC]
        facts["initial_positions"] = [row._asdict() for row in ours]
        facts["initial_orders"] = [row._asdict() for row in resting]
        if baseline:
            assert not ours and not resting, "pre-existing certification magic is not this run's"
        else:
            await session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
            for order in resting:
                await asyncio.to_thread(wait_demo_gate, server.root)
                sent = await session.order_send(
                    {
                        "action": mirror.TRADE_ACTION_REMOVE,
                        "symbol": order.symbol,
                        "order": order.ticket,
                        "magic": MAGIC,
                    }
                )
                verdict = await owner.first(verdict_of(sent.result.request_id), 30)
                facts["operations"].append({"remove": order.ticket, "verdict": verdict.result})
                assert verdict.result["retcode"] == mirror.TRADE_RETCODE_DONE, verdict.result
            for position in ours:
                await session.subscribe(Subscription(Stream.TICKS, position.symbol))
                info = (
                    await session.deferring(calls.Call.SYMBOL_INFO, symbol=position.symbol)
                ).result
                tick = (
                    await session.deferring(calls.Call.SYMBOL_INFO_TICK, symbol=position.symbol)
                ).result
                filling = (
                    mirror.ORDER_FILLING_FOK
                    if SymbolFilling(info.filling_mode) & SymbolFilling.FOK
                    else mirror.ORDER_FILLING_IOC
                )
                await asyncio.to_thread(wait_demo_gate, server.root)
                if position.type == mirror.POSITION_TYPE_BUY:
                    request = {
                        "action": mirror.TRADE_ACTION_DEAL,
                        "symbol": position.symbol,
                        "position": position.ticket,
                        "type": mirror.ORDER_TYPE_SELL,
                        "volume": position.volume,
                        "price": tick.bid,
                        "type_filling": filling,
                        "magic": MAGIC,
                    }
                else:
                    request = {
                        "action": mirror.TRADE_ACTION_DEAL,
                        "symbol": position.symbol,
                        "position": position.ticket,
                        "type": mirror.ORDER_TYPE_BUY,
                        "volume": position.volume,
                        "price": tick.ask,
                        "type_filling": filling,
                        "magic": MAGIC,
                    }
                sent = await session.order_send(request)
                verdict = await owner.first(verdict_of(sent.result.request_id), 30)
                facts["operations"].append(
                    {
                        "close": position.ticket,
                        "symbol": position.symbol,
                        "verdict": verdict.result,
                    }
                )
                assert verdict.result["retcode"] in (
                    mirror.TRADE_RETCODE_DONE,
                    mirror.TRADE_RETCODE_DONE_PARTIAL,
                ), verdict.result
                await session.unsubscribe(Subscription(Stream.TICKS, position.symbol))
        deadline = time.monotonic() + 30
        while True:
            positions = (await session.deferring(calls.Call.POSITIONS_GET)).result
            orders = (await session.deferring(calls.Call.ORDERS_GET)).result
            remaining_positions = [row for row in positions if row.magic == MAGIC]
            remaining_orders = [row for row in orders if row.magic == MAGIC]
            if not remaining_positions and not remaining_orders:
                break
            if time.monotonic() >= deadline:
                raise AssertionError("certification holdings remain after cleanup verdicts")
            await asyncio.sleep(0.2)
        facts.update(final_positions=[], final_orders=[], unix_s=time.time())
        save(server.root / ("account-baseline.json" if baseline else "account-cleanup.json"), facts)
        print("CERTIFICATION_HOLDINGS_ZERO", server.name, "baseline", baseline, flush=True)
    finally:
        await session.disconnect()


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", type=Case, choices=list(Case), required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--registry", type=Path, required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--expected-head", required=True)
    parser.add_argument("--functional-repo", default="")
    parser.add_argument("--resync-symbol", default="")
    parser.add_argument("--exclude-symbol", action="append", default=[])
    parser.add_argument("--first-tick-symbol", default="")
    parser.add_argument("--first-tick-from-msc", type=int, default=0)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args(argv)
    if shutil.which("bun") is None:
        parser.error("Bun is required to read the account registry")
    args.registry = args.registry.resolve()
    if not args.registry.is_file() or args.registry.suffix not in (".yaml", ".yml"):
        parser.error("--registry must name a YAML file")
    if args.evidence.exists():
        parser.error("--evidence must be a new directory")
    if CASES[args.case].demo and not args.functional_repo:
        parser.error("--functional-repo is required for a demo case")
    if args.case is Case.RESYNC and not args.resync_symbol:
        parser.error("--resync-symbol is required for resync")
    if args.case is Case.FIRST_TICK:
        if not args.first_tick_symbol or args.first_tick_from_msc <= 0:
            parser.error("first-tick requires a symbol and a positive starting millisecond")
    elif args.first_tick_symbol or args.first_tick_from_msc:
        parser.error("first-tick flags require --case first-tick")
    return args


async def validate_account(server, args):
    from mt5connector.wire import calls

    session, _ = await connect(server)
    try:
        info = (await session.deferring(calls.Call.ACCOUNT_INFO)).result
        assert (
            info.trade_allowed is CASES[args.case].demo
        ), "account trading mode does not match the case"
        listing = (await session.deferring(calls.Call.SYMBOLS_GET)).result
        names = {row.name for row in listing}
        requested = {args.symbol, *args.exclude_symbol}
        if args.resync_symbol:
            requested.add(args.resync_symbol)
        if args.first_tick_symbol:
            requested.add(args.first_tick_symbol)
        assert requested <= names, "a requested certification symbol is not listed"
        save(server.root / "account-mode.json", {"trade_allowed": info.trade_allowed})
    finally:
        await session.disconnect()


def collect_case(server, spec, began, ended, before):
    logs = pod("logs", "--timestamps", "--since", str(began), "--until", str(ended), server.name)
    (server.root / "case-container.log").write_text(
        redact(logs.stdout + logs.stderr, server.secrets)
    )
    if spec.probe:
        if spec.restarts:
            rows = (server.root / "probe-before-restart.tsv").read_text().splitlines()
        else:
            rows = pod(
                "exec",
                server.name,
                "python3",
                "-c",
                "import pathlib,sys;print(pathlib.Path(sys.argv[1]).read_text())",
                PROBE,
            ).stdout.splitlines()
        (server.root / "case-probe.tsv").write_text("\n".join([rows[0], *rows[before:]]) + "\n")
    failures = []
    metrics = []
    for xml in server.root.glob("case.xml"):
        for case in ET.parse(xml).iter("testcase"):
            for problem in case:
                if problem.tag in ("failure", "error", "skipped"):
                    failures.append(
                        {
                            "node": case.attrib["name"],
                            "kind": problem.tag,
                            "verbatim": problem.text or problem.attrib.get("message", ""),
                        }
                    )
            metrics.append(
                {**case.attrib, "stdout": [node.text or "" for node in case.findall("system-out")]}
            )
    save(
        server.root / "metrics.json",
        {"began_unix_s": began, "ended_unix_s": ended, "tests": metrics},
    )
    save(server.root / "failures.json", failures)
    return failures


def main(argv=None):
    global BASE, HEAD, PREFIX, REGISTRY
    sys.addaudithook(forbid_env)
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    sys.path[:0] = [
        str(WT / "packages/client"),
        str(WT / "packages/server"),
        str(WT / "tests/live"),
    ]
    args = arguments(argv)
    if not os.environ.get("INVOCATION_ID") or os.getpriority(os.PRIO_PROCESS, 0) < 10:
        raise RuntimeError("certification requires a nice-10 systemd user service")
    BASE = args.evidence.resolve()
    HEAD = args.expected_head
    REGISTRY = args.registry.resolve()
    PREFIX = "mt5-cert-" + HEAD[:7] + "-" + secrets.token_hex(3)
    verify_checkout()
    assert pod("image", "exists", args.image, check=False).returncode == 0, "image is not local"
    BASE.mkdir(parents=True, mode=0o700)
    image = pod("image", "inspect", "--format", "{{.Id}}", args.image).stdout.strip()
    (BASE / "image.id").write_text(image)
    if CASES[args.case].demo:
        os.environ["CERT_FUNCTIONAL_REPO"] = args.functional_repo
        wait_demo_gate(BASE)
    login = account(args.account)
    if CASES[args.case].demo:
        assert (
            AccountEnvironment(login.environment) is AccountEnvironment.DEMO
        ), "a demo case requires a demo registry entry"
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    if CASES[args.case].demo:
        suffix = "demo-" + args.case.value
    else:
        suffix = "ro-" + args.case.value
    server = Server(suffix, port, login, idle=2)
    save(
        server.root / "case-preparation.json",
        {
            "case": args.case,
            "symbol": args.symbol,
            "demo": CASES[args.case].demo,
            "excluded_symbols": args.exclude_symbol,
            "resync_symbol": args.resync_symbol,
            "first_tick_symbol": args.first_tick_symbol,
            "first_tick_from_msc": args.first_tick_from_msc,
        },
    )
    result = 1
    try:
        server.start(args.symbol)
        if CASES[args.case].probe:
            server.probe()
        asyncio.run(validate_account(server, args))
        if CASES[args.case].demo:
            asyncio.run(verify_demo_holdings(server, baseline=True))
        if CASES[args.case].history:
            asyncio.run(prepare_history(server, args.symbol))
        environment = server.environment(
            args.symbol,
            probe=CASES[args.case].probe,
            ceiling=CASES[args.case].ceiling,
            resync_symbol=args.resync_symbol,
        )
        environment["MT5_CERT_EXCLUDED_SYMBOLS"] = json.dumps(args.exclude_symbol)
        if CASES[args.case].demo:
            environment["RERUN_DEMO"] = "1"
            environment["CERT_FUNCTIONAL_REPO"] = args.functional_repo
        if args.case is Case.FIRST_TICK:
            environment["MT5_CERT_FIRST_TICK_SYMBOL"] = args.first_tick_symbol
            environment["MT5_CERT_FIRST_TICK_FROM_MSC"] = str(args.first_tick_from_msc)
        before = 0
        if CASES[args.case].probe:
            before = len(
                pod(
                    "exec",
                    server.name,
                    "python3",
                    "-c",
                    "import pathlib,sys;print(pathlib.Path(sys.argv[1]).read_text())",
                    PROBE,
                ).stdout.splitlines()
            )
        began = time.time()
        node = CASES[args.case].node
        result = server.pytest("case", [node, "-k", node.split("::")[1].split("[")[0]], environment)
        failures = collect_case(server, CASES[args.case], began, time.time(), before)
        if failures:
            result = 1
        save(
            server.root / "verdict.json",
            {"case": args.case, "exit_code": result, "failures": failures},
        )
    except BaseException:
        (server.root / "lifecycle-failure.txt").write_text(
            redact(traceback.format_exc(), server.secrets)
        )
        raise
    finally:
        try:
            if server.launched and CASES[args.case].demo:
                asyncio.run(verify_demo_holdings(server))
        except BaseException:
            (server.root / "cleanup-failure.txt").write_text(
                redact(traceback.format_exc(), server.secrets)
            )
            raise
        else:
            if not args.keep:
                server.close()
        redact_artifacts(BASE, server.secrets)
    return result


if __name__ == "__main__":
    sys.exit(main())
