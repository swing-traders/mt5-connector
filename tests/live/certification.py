"""Health observations and explicit controls for certification's throwaway server."""

import asyncio
import csv
import io
import json
import os
import re
import shutil
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import IntEnum, StrEnum
from http import HTTPStatus
from pathlib import Path, PurePosixPath
from urllib.error import HTTPError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import urlopen

from functional.pytest_gate import ChartServiceLost
from mt5connector.wire import calls
from mt5connector.wire.push_wire import ChartRole

SYNCED_S = 2 * calls.HISTORY_BUSY_S

# A live case's own safety timeout: a wait it bounds fails only on a hang, never judges the claim.
SAFETY_TIMEOUT_S = 600

# The broker archives certification reads; the empty custom polling fixture has no broker source.
COLD_READ_SYMBOL = "ACX.MAD"
PAUSED_READ_SYMBOL = "ARM.NAS.a"
HISTORY_SYMBOLS = (COLD_READ_SYMBOL, PAUSED_READ_SYMBOL)


def assert_history_symbol(symbol):
    assert (
        symbol in HISTORY_SYMBOLS
    ), f"a live case reads history only on {', '.join(HISTORY_SYMBOLS)}, not {symbol!r}"


async def synced(session, call, **arguments):
    """A cold read's answer, honoring deferrals within two history bounds."""
    return await asyncio.wait_for(session.deferring(call, **arguments), SYNCED_S)


def read_health(url):
    parts = urlsplit(url)
    endpoint = urlunsplit(
        ("https" if parts.scheme == "wss" else "http", parts.netloc, "/health", "", "")
    )

    try:
        response = urlopen(endpoint, timeout=5)
    except HTTPError as failure:
        response = failure
    with response:
        return HTTPStatus(response.status), json.load(response)


async def health(url):
    return await asyncio.to_thread(read_health, url)


async def chart_service(url):
    status, body = await health(url)
    assert status is HTTPStatus.OK and body["result"]["spawner"], body
    return body


async def wait_chart_service(url):
    deadline = time.monotonic() + SAFETY_TIMEOUT_S
    while True:
        status, body = await health(url)
        if status is HTTPStatus.OK and body["result"]["spawner"]:
            return body
        if time.monotonic() >= deadline:
            raise ChartServiceLost(body)
        await asyncio.sleep(1)


async def until(read, accepts, seconds, description, interval=0.02):
    deadline = time.monotonic() + seconds
    while True:
        value = await read()
        if accepts(value):
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(f"{description} not observed within {seconds} s")
        await asyncio.sleep(interval)


async def observed_pending(url, coroutines):
    """The completed answers and roles observed while those reads were pending."""
    tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
    roles = set()
    try:
        while not all(task.done() for task in tasks):
            status, body = await health(url)
            assert status is HTTPStatus.OK, body
            roles.update(ChartRole[row["role"].upper()] for row in body["result"]["pending"])
            await asyncio.sleep(0)
        return [task.result() for task in tasks], roles
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def with_chart_service(url, awaitable):
    pending = asyncio.ensure_future(awaitable)
    try:
        while not pending.done():
            await chart_service(url)
            await asyncio.wait({pending}, timeout=1)
        return pending.result()
    finally:
        if not pending.done():
            pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


async def publisher_ready(session, symbol):
    return await with_chart_service(
        session._config.ws_url, synced(session, calls.Call.SYMBOL_INFO_TICK, symbol=symbol)
    )


def container_log_time(line):
    value = datetime.fromisoformat(line.split(" ", 1)[0])
    if value.tzinfo is None:
        raise ValueError("container log timestamp has no timezone")
    return value.timestamp()


def journal_event_time(line):
    match = re.search(r" (?:experts|terminal): [^\t]*\t[^\t]*\t(\d{2}:\d{2}:\d{2}\.\d{3})\t", line)
    if match is None:
        return None
    delivered = datetime.fromtimestamp(container_log_time(line), UTC)
    clock = datetime.strptime(match[1], "%H:%M:%S.%f").time()
    event = delivered.replace(
        hour=clock.hour, minute=clock.minute, second=clock.second, microsecond=clock.microsecond
    )
    if event > delivered:
        event -= timedelta(days=1)
    return event.timestamp()


def journal_after(log, acknowledged_at):
    lines = []
    for line in log.splitlines():
        event = journal_event_time(line)
        if event is not None and event >= acknowledged_at:
            lines.append(line)
    return lines


def retained_publisher_closes(log, now, seconds):
    symbols = set()
    for line in log.splitlines():
        match = re.search(
            r"the publisher chart of (.+?)(?: out of use| neither closed|, asked for)", line
        )
        left = re.search(r"publisher EA for (.+?) left its chart out of use: closing it", line)
        if "closing it" in line and (match is not None or left is not None):
            symbol = match[1] if match is not None else left[1]
            if container_log_time(line) >= now - seconds:
                symbols.add(symbol)
    return symbols


class ProbeEvent(StrEnum):
    START = "START"
    CHART_ADDED = "CHART_ADDED"
    CHART_GONE = "CHART_GONE"
    WATCH_SELECTED = "WATCH_SELECTED"
    WATCH_GONE = "WATCH_GONE"
    WATCH_HELD = "WATCH_HELD"
    CONNECTED = "CONNECTED"
    DISCONNECTED = "DISCONNECTED"
    ACK = "ACK"
    FAILED = "FAILED"
    TRADE_OPEN = "TRADE_OPEN"
    TRADE_CLOSED = "TRADE_CLOSED"
    FIRST_TICK = "FIRST_TICK"
    STORE_FIRST = "STORE_FIRST"
    FRAME_FIRST = "FRAME_FIRST"
    CHART_SAMPLE = "CHART_SAMPLE"
    STORE_SETTLED = "STORE_SETTLED"
    TICK_WINDOW = "TICK_WINDOW"
    TICK_WINDOWS_DONE = "TICK_WINDOWS_DONE"
    STOPPED = "STOPPED"
    SERVER_FIRST = "SERVER_FIRST"


class ProbeCommand(IntEnum):
    OPEN_STRAY = 1
    CLOSE_SYMBOL = 2
    SELECT_SYMBOL = 3
    FIND_PUBLISHER = 4
    CREATE_TICKS = 5
    BURST_TICKS = 6
    TRADE_SESSION = 7
    LOG_BOUNDARY = 8
    FIRST_TICK_READ = 9
    SETTLE_STORE = 10
    FIRST_TICK_WINDOWS = 11
    RELOAD_SPAWNER = 12
    APPLY_PUBLISHER = 13
    OPEN_PUBLISHER = 14
    CREATE_EMPTY_HISTORY = 15
    SEED_TICK = 16


@dataclass(frozen=True)
class Observation:
    microseconds: int
    event: ProbeEvent
    symbol: str
    chart: int
    selected: bool
    visible: bool
    positions: int
    orders: int
    token: str
    value: int = 0
    last_error: int = 0
    chart_count: int = 0
    walk_us: int = 0
    symbol_us: int = 0
    copied: int = 0
    from_msc: int = 0
    to_msc: int = 0
    elapsed_us: int = 0


def probe_epoch(log, rows):
    for row in reversed(rows):
        if row.event is ProbeEvent.ACK:
            matches = [line for line in log.splitlines() if f"log boundary {row.token}" in line]
            if matches:
                stamp = journal_event_time(matches[-1])
                assert stamp is not None, matches
                return stamp - row.microseconds / 1_000_000
    raise AssertionError("the probe's clock boundary is missing")


def assert_stray_closed(log, rows, created):
    assert f"ticks: chart {created.chart} reads as '{created.symbol}'" in log, log
    assert f"ticks: closed chart {created.chart} of '{created.symbol}'" in log, log
    assert created.chart not in listed_charts(rows), rows


class _LogFile:
    """A growing container log as an asynchronous line reader."""

    def __init__(self, source: io.BufferedReader, since: float):
        self._source = source
        self._since = since

    async def readline(self):
        pending = b""
        while True:
            chunk = self._source.readline()
            if chunk:
                pending += chunk
                if pending.endswith(b"\n"):
                    line = pending
                    pending = b""
                    if container_log_time(line.decode()) >= self._since:
                        return line
            else:
                await asyncio.sleep(0.001)


class Throwaway:
    """An explicitly named certification container and its terminal probe."""

    def __init__(self):
        self.container = os.environ["MT5_CERT_CONTAINER"]
        self.network = os.environ["MT5_CERT_NETWORK"]
        self.probe_file = os.environ["MT5_CERT_PROBE_FILE"]
        log_file = os.environ.get("MT5_CERT_LOG_FILE")
        self.log_file = Path(log_file) if log_file is not None else None
        if self.log_file is not None and not self.log_file.is_file():
            raise ValueError("MT5_CERT_LOG_FILE must name an existing file")
        self.control_file = str(
            PurePosixPath(self.probe_file).with_name("connector-chart-probe.commands.tsv")
        )
        self.resync_symbol = os.environ["MT5_CERT_RESYNC_SYMBOL"]
        self.runtime = (
            os.environ.get("MT5_CERT_RUNTIME") or shutil.which("docker") or shutil.which("podman")
        )
        if self.runtime is None:
            raise RuntimeError("certification needs docker or podman")
        self.network_cut = False
        self._observation_lock = asyncio.Lock()
        self._probe_start = ""
        self._probe_offset = 0
        self._probe_fields = None
        self._observations = []
        self._scenario_start = 0

    async def run(self, *arguments, input_text=None, combine_output=False):
        process = await asyncio.create_subprocess_exec(
            self.runtime,
            *arguments,
            stdin=asyncio.subprocess.PIPE if input_text is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT if combine_output else asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(
            process.communicate(None if input_text is None else input_text.encode()),
            SAFETY_TIMEOUT_S,
        )
        if process.returncode:
            raise AssertionError(f"container control failed: {(stderr or stdout).decode()}")
        return stdout.decode()

    async def logs(self, since):
        return await self.run(
            "logs", "--timestamps", "--since", str(since), self.container, combine_output=True
        )

    @asynccontextmanager
    async def follow_logs(self, since):
        # A pending close can finish before the runtime forwards its journal entry.
        if self.log_file is not None:
            with self.log_file.open("rb") as source:
                yield _LogFile(source, since)
        else:
            process = await asyncio.create_subprocess_exec(
                self.runtime,
                "logs",
                "--follow",
                "--timestamps",
                "--since",
                str(since),
                self.container,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            try:
                yield process.stdout
            finally:
                if process.returncode is None:
                    process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), 5)
                except TimeoutError:
                    process.kill()
                    await process.wait()

    async def begin_scenario(self):
        """Judges only probe rows written from now on, so an earlier case's failed command fails
        that case alone."""
        self._scenario_start = len(await self._probe_rows())

    async def observations(self):
        rows = await self._probe_rows()
        failures = [row for row in rows[self._scenario_start :] if row.event is ProbeEvent.FAILED]
        assert not failures, f"terminal probe failed: {failures}"
        return rows

    async def _probe_rows(self):
        async with self._observation_lock:
            offset_text, start_text, contents = (
                await self.run(
                    "exec",
                    self.container,
                    "python3",
                    "-c",
                    "import json,sys; "
                    "f=open(sys.argv[1],'rb'); start=(f.readline()+f.readline()).decode(); "
                    "offset=int(sys.argv[2]); "
                    "offset=offset if start==sys.argv[3] and f.seek(0,2)>=offset else 0; "
                    "f.seek(offset); data=f.read(); data=data[:data.rfind(b'\\n')+1]; "
                    "sys.stdout.write(str(offset+len(data))+'\\n'+json.dumps(start)"
                    "+'\\n'+data.decode())",
                    self.probe_file,
                    str(self._probe_offset),
                    self._probe_start,
                )
            ).split("\n", 2)
            start = json.loads(start_text)
            offset = int(offset_text)
            reset = start != self._probe_start or offset < self._probe_offset
            rows = csv.DictReader(
                io.StringIO(contents),
                fieldnames=None if reset else self._probe_fields,
                delimiter="\t",
            )
            added = []
            for row in rows:
                added.append(
                    Observation(
                        int(row["microseconds"]),
                        ProbeEvent(row["event"]),
                        row["symbol"],
                        int(row["chart"]),
                        row["selected"] == "1",
                        row["visible"] == "1",
                        int(row["positions"]),
                        int(row["orders"]),
                        row["token"],
                        int(row["value"]),
                        int(row["last_error"]),
                        int(row["chart_count"]),
                        int(row["walk_us"]),
                        int(row["symbol_us"]),
                        int(row["copied"]),
                        int(row["from_msc"]),
                        int(row["to_msc"]),
                        int(row["elapsed_us"]),
                    )
                )
                if len(added) % 256 == 0:
                    await asyncio.sleep(0)
            result = added if reset else self._observations + added
            assert result and result[0].event is ProbeEvent.START, "terminal probe is not running"
            if reset:
                # A restarted probe's new file is written wholly after the scenario's boundary.
                self._scenario_start = 0
            self._probe_start = start
            self._probe_offset = offset
            self._probe_fields = rows.fieldnames
            self._observations = result
            return list(result)

    async def command(self, operation, symbol, *, argument=0, pause_terminal=False):
        token = str(time.monotonic_ns())
        if operation is ProbeCommand.OPEN_STRAY:
            # The probe's wait, in seconds, for MT5 to list a stray whose open answered 4102.
            argument = SAFETY_TIMEOUT_S
        write_command = (
            "import pathlib,sys; p=pathlib.Path(sys.argv[1]); t=p.with_suffix('.next'); "
            "t.write_text(sys.stdin.read(),encoding='utf-8'); t.replace(p)"
        )
        if pause_terminal:
            # Stop at the probe's flush, before another container round trip can lose the stray.
            write_command += (
                "\nimport os,signal,time\n"
                "probe=pathlib.Path(sys.argv[2]); token=sys.argv[3]; "
                "deadline=time.monotonic()+float(sys.argv[4])\n"
                "while not any('\\tACK\\t' in row and '\\t'+token+'\\t' in row "
                "for row in probe.read_text().splitlines()):\n"
                " assert time.monotonic()<deadline, 'probe acknowledgement missing'\n"
                " time.sleep(0.001)\n"
                "found=False\n"
                "for p in pathlib.Path('/proc').glob('[0-9]*/cmdline'):\n"
                " try: command=p.read_bytes().split(b'\\0')[0].lower()\n"
                " except FileNotFoundError: continue\n"
                " if command.endswith(b'terminal64.exe'):\n"
                "  os.kill(int(p.parent.name),signal.SIGSTOP); found=True\n"
                "assert found, 'terminal process missing'\n"
            )
        await self.run(
            "exec",
            "-i",
            self.container,
            "python3",
            "-c",
            write_command,
            self.control_file,
            self.probe_file,
            token,
            str(SAFETY_TIMEOUT_S),
            input_text=f"{token}\t{operation.value}\t{symbol}\t{argument}\n",
        )
        if operation is ProbeCommand.SETTLE_STORE:
            seconds = calls.HISTORY_BUSY_S + 60
        elif operation in (ProbeCommand.FIRST_TICK_READ, ProbeCommand.FIRST_TICK_WINDOWS):
            seconds = 2 * calls.HISTORY_BUSY_S
        else:
            seconds = SAFETY_TIMEOUT_S
        rows = await until(
            self.observations,
            lambda rows: any(row.event is ProbeEvent.ACK and row.token == token for row in rows),
            seconds,
            "terminal probe command acknowledgement",
        )
        return next(row for row in rows if row.event is ProbeEvent.ACK and row.token == token)

    async def resume_terminal(self):
        await self.run(
            "exec",
            self.container,
            "/bin/sh",
            "-ec",
            "found=0; for p in /proc/[0-9]*; do "
            'if head -z -n 1 "$p/cmdline" 2>/dev/null | grep -ziq "terminal64[.]exe$"; then '
            'kill -CONT "${p#/proc/}"; found=1; fi; done; test "$found" = 1',
        )

    async def terminal_host_pid(self):
        """terminal64.exe's host PID, which a host signal reaches without a container round trip."""
        listing = await self.run("top", self.container, "hpid", "args")
        pids = [
            int(row.split(None, 1)[0])
            for row in listing.splitlines()[1:]
            if re.match(r"\d+\s+[A-Za-z]:\\[^/]*\\terminal64\.exe(?:\s|$)", row, re.IGNORECASE)
        ]
        assert len(pids) == 1, f"expected one terminal process: {listing}"
        return pids[0]

    async def first_tick(self, symbol, *, from_msc):
        acknowledged = await self.command(ProbeCommand.FIRST_TICK_READ, symbol, argument=from_msc)
        rows = [row for row in await self.observations() if row.token == acknowledged.token]
        tick = next(row for row in rows if row.event is ProbeEvent.FIRST_TICK)
        store = next(row for row in rows if row.event is ProbeEvent.STORE_FIRST)
        frame = next(row for row in rows if row.event is ProbeEvent.FRAME_FIRST)
        return {
            "from_msc": from_msc,
            "first_tick_msc": tick.value,
            "store_first": store.value,
            "frame_first": frame.value,
            "last_error": tick.last_error,
        }

    async def trade_session_open(self, symbol):
        acknowledged = await self.command(ProbeCommand.TRADE_SESSION, symbol)
        state = next(
            row
            for row in await self.observations()
            if row.token == acknowledged.token
            and row.event in (ProbeEvent.TRADE_OPEN, ProbeEvent.TRADE_CLOSED)
        )
        return state.event is ProbeEvent.TRADE_OPEN

    async def caught_up_log(self, since):
        boundary = await self.command(ProbeCommand.LOG_BOUNDARY, "")
        return await until(
            lambda: self.logs(since),
            lambda log: f"chart probe: log boundary {boundary.token}" in log,
            SAFETY_TIMEOUT_S,
            "delivery of the terminal journal boundary",
        )

    async def history_snapshot(self, symbol):
        return json.loads(
            await self.run(
                "exec",
                self.container,
                "python3",
                "-c",
                "import json,os,sys; "
                "from mt5connector.server.settings import read_hub_settings; "
                "root=read_hub_settings(os.environ).history_store; "
                "record=root/'.mt5-connector/resync.json'; "
                "print(json.dumps({'symbol':sys.argv[1],"
                "'files':sorted(map(str,root.glob('*/ticks/'+sys.argv[1]+'/*.tkc'))),"
                "'resync':json.loads(record.read_text()) if record.exists() else None}))",
                symbol,
            )
        )

    async def cut_network(self):
        if Path(self.runtime).name == "podman":
            # Disconnect reloads rootless port forwarding and drops consumer sockets.
            await self._broker_route("add", "unreachable", "default", "metric", "0")
        else:
            await self.run("network", "disconnect", self.network, self.container)
        self.network_cut = True

    async def restore_network(self):
        if self.network_cut:
            if Path(self.runtime).name == "podman":
                await self._broker_route("del", "unreachable", "default", "metric", "0")
            else:
                await self.run("network", "connect", self.network, self.container)
            self.network_cut = False

    async def _broker_route(self, *arguments):
        pid = (await self.run("inspect", "--format", "{{.State.Pid}}", self.container)).strip()
        await self.run(
            "unshare",
            "nsenter",
            "--target",
            pid,
            "--net",
            "ip",
            "route",
            *arguments,
        )

    async def start(self):
        await self.run("start", self.container)


def listed_charts(rows):
    charts = {}
    for row in rows:
        if row.event is ProbeEvent.CHART_ADDED:
            charts[row.chart] = row.symbol
        elif row.event is ProbeEvent.CHART_GONE:
            charts.pop(row.chart, None)
    return charts


def selected_symbols(rows):
    symbols = {}
    for row in rows:
        if row.event in (ProbeEvent.WATCH_SELECTED, ProbeEvent.WATCH_HELD):
            symbols[row.symbol] = row
        elif row.event is ProbeEvent.WATCH_GONE:
            symbols.pop(row.symbol, None)
    return symbols
