"""Burst-test the candidate execution EA on the configured demo login: each round sends unloaded
minimum-volume market entries one by one, then every node's entry on every symbol released
together, then unloaded entries again. Every loaded entry must fall within the same symbol's
unloaded baseline + 32 ms, timed from the hub's receipt to the EA's OrderSendAsync return by the
hub's and the EA's own records."""

import argparse
import asyncio
import collections
import fcntl
import re
import shutil
import signal
import statistics
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from mt5connector.client.errors import HubAnswerError, HubTimeout, NotServed, ServerUnreachable
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.history_wire import Series
from mt5connector.wire.push_wire import (
    CommandKind,
    CommandSide,
    Stream,
    Subscription,
    TransactionType,
)

from . import ROOT
from .certify import CALL_SECONDS, SETTLE_SECONDS, FillCapability
from .runtime import Runtime
from .session import Log
from .settings import Redactor, load, write

# A loaded entry's allowance over its symbol's unloaded baseline, in microseconds.
ALLOWANCE_US = 32_000
# Node n trades under MAGIC + n.
MAGIC = 7_490_100
DEVIATION_POINTS = 50
# A quote older than this is not a symbol the market trades now.
FRESH_QUOTE_S = 60
# How long the hub's and the EA's timing lines may take to reach the container's log.
LOG_WAIT_S = 120
EXECUTION_WAIT_S = 120
# A publisher's first tick count after a subscription can hold its reads past their deadline.
PUBLISHER_WAIT_S = 300
HUB_TIMING = re.compile(
    r"order timing: hub_id=(\d+) symbol=(\S+) comment=(\S+) H_RX=(\d+) H_WRITE=(\S+) "
    r"H_ANSWER=(\S+)"
)
EA_TIMING = re.compile(
    r"order timing: hub_id=(\d+) pass=(\d+) position=(\d+) E_READ=(\d+) E_CALL=(\d+) "
    r"E_RETURN=(\d+) sent=(\w+) retcode=(\d+) request_id=(\d+) symbol=(\S+) magic=(\d+) "
    r"comment=(\S+)"
)
DRAIN_TIMING = re.compile(r"drain timing: pass=(\d+) orders=(\d+) E_START=(\d+) E_END=(\d+)")
# The hub's and the EA's lines a failure prints beside the timing lines.
DECISIVE = re.compile(
    r"order timing|drain timing|refused a trade request|execution EA|went past its deadline"
)


class Phase(StrEnum):
    """Where in its round an entry is sent."""

    BEFORE = "u0"
    BURST = "b"
    AFTER = "u1"


class Verdict(StrEnum):
    PASS = "pass"
    FAIL = "fail"
    INCONCLUSIVE = "inconclusive"


class BurstFailure(RuntimeError):
    """A setup, burst, event, cleanup or timing condition of the burst test failed."""


@dataclass
class Entry:
    """One measured market entry and what came of it."""

    round: int
    phase: Phase
    node: int
    symbol: str
    comment: str
    request_id: int | None = None


@dataclass
class Node:
    """One consumer session standing for a node: its magic and the REQUEST verdicts of its magic
    that reached it, by MQL5 request id."""

    index: int
    magic: int
    session: object = None
    verdicts: dict[int, list[binary.TradeTransaction]] = field(default_factory=dict)
    waiting: dict[int, asyncio.Future] = field(default_factory=dict)

    def take(self, frame) -> None:
        if (
            isinstance(frame, binary.TradeTransaction)
            and frame.transaction["type"] == TransactionType.REQUEST
            and frame.request["magic"] == self.magic
        ):
            request_id = frame.result["request_id"]
            self.verdicts.setdefault(request_id, []).append(frame)
            future = self.waiting.pop(request_id, None)
            if future is not None and not future.done():
                future.set_result(frame)

    async def verdict(self, request_id: int) -> binary.TradeTransaction:
        """The REQUEST transaction of the request id, within the settlement bound."""
        if request_id in self.verdicts:
            return self.verdicts[request_id][0]
        future = asyncio.get_running_loop().create_future()
        self.waiting[request_id] = future
        try:
            return await asyncio.wait_for(future, SETTLE_SECONDS)
        except TimeoutError:
            raise BurstFailure(
                f"node {self.index}: no verdict of request {request_id} within "
                f"{SETTLE_SECONDS} s"
            ) from None


class Burst:
    """One run of the burst test against a booted candidate image."""

    def __init__(self, runtime, container, port, values, *, nodes, symbols, rounds) -> None:
        self.runtime = runtime
        self.container = container
        self.port = port
        self.values = values
        self.node_count = nodes
        self.symbol_count = symbols
        self.rounds = rounds
        self.run_id = uuid.uuid4().hex[:4]
        self.nodes = [Node(index, MAGIC + index) for index in range(nodes)]
        self.control = None
        self.symbols: list[str] = []
        self.volume: dict[str, float] = {}
        self.entries: list[Entry] = []
        self.closes = 0

    def report(self, message: str) -> None:
        print(self.runtime.redact(message), flush=True)

    async def connect(self) -> None:
        """Connects the control session and each node's, every node subscribed to trade
        transactions before any order of it is sent."""
        self.control = await self._session(lambda frame: None)
        for node in self.nodes:
            # A wait left by an earlier connection belongs to its event loop.
            node.waiting.clear()
            node.session = await self._session(node.take)
            await node.session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))

    async def disconnect(self) -> None:
        for session in [self.control, *(node.session for node in self.nodes)]:
            if session is not None and session.connected:
                await session.disconnect()

    async def _session(self, on_frame):
        from mt5connector.client.config import MT5Config
        from mt5connector.client.hub import HubSession

        session = HubSession(
            MT5Config(account=1, server="unused", ws_url=f"ws://127.0.0.1:{self.port}"),
            asyncio.get_running_loop(),
            on_frame,
            None,
            Log(self.runtime),
        )
        await asyncio.wait_for(session.connect(), CALL_SECONDS)
        return session

    async def read(self, call: calls.Call, **arguments):
        answered = await asyncio.wait_for(self.control.deferring(call, **arguments), CALL_SECONDS)
        return answered.result

    # ── Preparation ───────────────────────────────────────────────────────────

    async def prepare(self) -> None:
        account = await self.read(calls.Call.ACCOUNT_INFO)
        self.runtime.redact.hide(account.name, account.company)
        if (
            account.login != int(self.values["MT5_LOGIN"])
            or account.server != self.values["MT5_SERVER"]
        ):
            raise BurstFailure("the authenticated login or server does not match")
        if account.trade_mode != mirror.ACCOUNT_TRADE_MODE_DEMO:
            raise BurstFailure("the burst test requires a demo login")
        if not account.trade_allowed:
            raise BurstFailure("the account does not allow trading")
        terminal = await self.read(calls.Call.TERMINAL_INFO)
        if not terminal.connected or not terminal.trade_allowed:
            raise BurstFailure("the terminal is disconnected or does not allow trading")
        positions = await self.read(calls.Call.POSITIONS_GET)
        orders = await self.read(calls.Call.ORDERS_GET)
        if positions or orders:
            raise BurstFailure(
                f"the login holds {len(positions)} positions and {len(orders)} pending orders; "
                "the burst test runs only on an empty account"
            )
        await self._select_symbols()
        await self._open_execution_chart()
        for node in self.nodes:
            for symbol in self.symbols:
                await node.session.subscribe(Subscription(Stream.TICKS, symbol))
                await node.session.subscribe(Subscription(Stream.BARS, symbol, Series.M1))
                await node.session.subscribe(Subscription(Stream.BARS, symbol, Series.M5))
        await self._await_publishers()

    async def _await_publishers(self) -> None:
        """Waits until each symbol's publisher answers a quote read, its first tick count after
        the subscriptions done, so no measured entry's price read waits on one."""
        deadline = time.monotonic() + PUBLISHER_WAIT_S
        for symbol in self.symbols:
            while True:
                try:
                    await self.read(calls.Call.SYMBOL_INFO_TICK, symbol=symbol)
                    break
                except HubTimeout:
                    if time.monotonic() > deadline:
                        raise BurstFailure(
                            f"the publisher of {symbol} answered no quote read within "
                            f"{PUBLISHER_WAIT_S} s"
                        ) from None
        self.report("every publisher answers")

    async def _select_symbols(self) -> None:
        """The first symbols by name the market trades now: fully tradeable, a positive minimum
        volume, FOK or IOC filling, and a fresh two-sided quote."""
        listing = sorted(await self.read(calls.Call.SYMBOLS_GET), key=lambda row: row.name)
        for row in listing:
            if len(self.symbols) == self.symbol_count:
                break
            if (
                row.trade_mode == mirror.SYMBOL_TRADE_MODE_FULL
                and row.volume_min > 0
                and row.filling_mode & (FillCapability.FOK | FillCapability.IOC)
            ):
                tick = await self.read(calls.Call.SYMBOL_INFO_TICK, symbol=row.name)
                age = time.time() - tick.time
                if tick.bid > 0 and tick.ask > 0 and age < FRESH_QUOTE_S:
                    self.symbols.append(row.name)
                    self.volume[row.name] = row.volume_min
                else:
                    self.report(
                        f"symbol {row.name} passed over: bid {tick.bid}, ask {tick.ask}, "
                        f"quote {age:.0f} s old"
                    )
        if len(self.symbols) < self.symbol_count:
            modes = collections.Counter(
                row.trade_calc_mode
                for row in listing
                if row.trade_mode == mirror.SYMBOL_TRADE_MODE_FULL
            )
            self.report(
                f"{len(listing)} symbols listed; fully tradeable by calc mode: {dict(modes)}"
            )
            raise BurstFailure(
                f"only {len(self.symbols)} symbols are tradeable now, not {self.symbol_count}"
            )
        for symbol in self.symbols:
            self.report(f"symbol {symbol}: minimum volume {self.volume[symbol]}")

    async def _open_execution_chart(self) -> None:
        """Has the hub request the execution chart with an order it refuses unsent, then waits
        for the execution EA's hello."""
        probe = self.submit_intent(self.symbols[0], 0.0, MAGIC, f"{self.run_id}-probe")
        try:
            await asyncio.wait_for(self.control.request(calls.Call.SUBMIT, **probe), CALL_SECONDS)
        except NotServed:
            pass
        else:
            raise BurstFailure("an execution EA was already serving before the burst test asked")
        deadline = time.monotonic() + EXECUTION_WAIT_S
        while not re.search(r"execution EA for \S+ connected", self.logs()):
            if time.monotonic() > deadline:
                raise BurstFailure(f"no execution EA connected within {EXECUTION_WAIT_S} s")
            await asyncio.sleep(1)
        self.report("the execution EA is connected")

    def logs(self) -> str:
        return self.runtime.logs(self.container)

    # ── Orders ────────────────────────────────────────────────────────────────

    @staticmethod
    def submit_intent(symbol: str, volume: float, magic: int, comment: str) -> dict:
        """A market buy's submit intent, which the execution EA prices at the send."""
        return {
            "symbol": symbol,
            "magic": magic,
            "comment": comment,
            "side": CommandSide.BUY,
            "kind": CommandKind.MARKET,
            "volume": volume,
            "price": 0.0,
            "trigger": 0.0,
            "expiry": 0,
            "deviation": DEVIATION_POINTS,
        }

    def entry_intent(self, entry: Entry) -> dict:
        return self.submit_intent(
            entry.symbol, self.volume[entry.symbol], self.nodes[entry.node].magic, entry.comment
        )

    async def send(self, node: Node, call: calls.Call, intent: dict, what: str) -> int:
        """Sends one order intent once and returns its MQL5 request id; any answer but sent
        fails."""
        try:
            answered = await node.session.request(call, **intent)
        except (HubAnswerError, ServerUnreachable) as failure:
            raise BurstFailure(f"{what}: unknown or refused: {failure}") from None
        ((_, result, error),) = ((row.request, row.result, row.error) for row in answered.result)
        if result["retcode"] == mirror.TRADE_RETCODE_TOO_MANY_REQUESTS:
            raise BurstFailure(f"{what}: refused 10024, too many requests")
        if result["retcode"] != mirror.TRADE_RETCODE_PLACED:
            raise BurstFailure(
                f"{what}: refused by the terminal with retcode {result['retcode']}, "
                f"MQL5 error {error}"
            )
        return result["request_id"]

    async def settled(self, node: Node, request_id: int, what: str) -> None:
        verdict = await node.verdict(request_id)
        retcode = verdict.result["retcode"]
        if retcode == mirror.TRADE_RETCODE_TOO_MANY_REQUESTS:
            raise BurstFailure(f"{what}: the venue refused 10024, too many requests")
        if retcode != mirror.TRADE_RETCODE_DONE:
            raise BurstFailure(f"{what}: the venue's verdict is retcode {retcode}, not done")

    async def entered(self, entry: Entry, intent: dict) -> None:
        node = self.nodes[entry.node]
        entry.request_id = await self.send(node, calls.Call.SUBMIT, intent, entry.comment)
        await self.settled(node, entry.request_id, entry.comment)

    async def flatten(self) -> None:
        """Closes every position of the test's magics by its identifier and volume from fresh
        account reads, each attempted whatever came of the one before, then confirms the login flat;
        another magic's position or any pending order is left as found and fails."""
        magics = {node.magic: node for node in self.nodes}
        positions = await self.read(calls.Call.POSITIONS_GET)
        orders = await self.read(calls.Call.ORDERS_GET)
        foreign = [item for item in [*positions, *orders] if item.magic not in magics]
        if foreign:
            raise BurstFailure("a position or order of another magic is on the login; left as is")
        if orders:
            raise BurstFailure(f"{len(orders)} pending orders of the test's magics are open")
        if any(position.type != mirror.POSITION_TYPE_BUY for position in positions):
            raise BurstFailure("a position of the test's magics is not a buy")
        failures = []
        for position in positions:
            self.closes += 1
            node = magics[position.magic]
            what = f"close of position {position.identifier}"
            try:
                request_id = await self.send(
                    node,
                    calls.Call.CLOSE,
                    {
                        "symbol": position.symbol,
                        "magic": position.magic,
                        "comment": f"{self.run_id}-c{self.closes}",
                        "position": position.identifier,
                        "side": CommandSide.SELL,
                        "volume": position.volume,
                        "deviation": DEVIATION_POINTS,
                    },
                    what,
                )
                await self.settled(node, request_id, what)
            except BurstFailure as failure:
                failures.append(str(failure))
            except (HubAnswerError, ServerUnreachable, TimeoutError) as failure:
                failures.append(f"{what}: {type(failure).__name__}: {failure}")
        if failures:
            raise BurstFailure("; ".join(failures))
        await self.confirm_flat()

    async def confirm_flat(self) -> None:
        """Two account-wide reads one second apart, both with no position and no order, within the
        settlement bound."""
        deadline = time.monotonic() + SETTLE_SECONDS
        flat_reads = 0
        while flat_reads < 2:
            if time.monotonic() > deadline:
                raise BurstFailure(f"the login is not flat within {SETTLE_SECONDS} s")
            positions = await self.read(calls.Call.POSITIONS_GET)
            orders = await self.read(calls.Call.ORDERS_GET)
            if positions or orders:
                flat_reads = 0
            else:
                flat_reads += 1
            if flat_reads < 2:
                await asyncio.sleep(1)

    # ── Rounds ────────────────────────────────────────────────────────────────

    def entry(self, round_: int, phase: Phase, node: int, index: int) -> Entry:
        entry = Entry(
            round_,
            phase,
            node,
            self.symbols[index],
            f"{self.run_id}-{round_}{phase}-{node}-{index}",
        )
        self.entries.append(entry)
        return entry

    async def unloaded(self, round_: int, phase: Phase) -> None:
        for index in range(len(self.symbols)):
            entry = self.entry(round_, phase, (round_ + index) % self.node_count, index)
            await self.entered(entry, self.entry_intent(entry))
            await self.flatten()

    async def burst(self, round_: int) -> None:
        entries = [
            self.entry(round_, Phase.BURST, node, index)
            for node in range(self.node_count)
            for index in range(len(self.symbols))
        ]
        intents = [self.entry_intent(entry) for entry in entries]
        start = asyncio.Event()

        async def released(entry: Entry, intent: dict) -> None:
            await start.wait()
            await self.entered(entry, intent)

        sending = [
            asyncio.ensure_future(released(entry, intent))
            for entry, intent in zip(entries, intents, strict=True)
        ]
        # Every sender waits on the event before any is released.
        await asyncio.sleep(0)
        start.set()
        outcomes = await asyncio.gather(*sending, return_exceptions=True)
        failures = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
        if failures:
            for failure in failures:
                self.report(f"burst {round_}: {failure}")
            raise BurstFailure(f"burst {round_}: {len(failures)} of {len(entries)} entries failed")
        await self.flatten()

    async def run(self) -> None:
        await self.prepare()
        for round_ in range(1, self.rounds + 1):
            self.report(f"round {round_} starts at {time.strftime('%H:%M:%S', time.gmtime())} UTC")
            await self.unloaded(round_, Phase.BEFORE)
            await self.burst(round_)
            await self.unloaded(round_, Phase.AFTER)
            self.report(f"round {round_} ended flat")

    def verdicts_matched(self) -> bool:
        """Whether every entry's verdict reached its own node and every verdict of a test magic is
        an entry's or a close's; prints each request whose verdict arrived more than once."""
        claimed = {(entry.node, entry.request_id) for entry in self.entries}
        matched = True
        for node in self.nodes:
            for request_id, verdicts in node.verdicts.items():
                if len(verdicts) != 1:
                    self.report(
                        f"node {node.index}: request {request_id}: {len(verdicts)} verdicts"
                    )
                    for verdict in verdicts:
                        self.report(
                            f"  transaction {verdict.transaction}; request {verdict.request}; "
                            f"result {verdict.result}"
                        )
            for entry in self.entries:
                if entry.node == node.index and entry.request_id not in node.verdicts:
                    matched = False
                    self.report(f"{entry.comment}: its verdict never reached node {node.index}")
        unclaimed = sum(
            1
            for node in self.nodes
            for request_id in node.verdicts
            if (node.index, request_id) not in claimed
        )
        self.report(
            f"verdicts: {len(claimed)} entries, {unclaimed} other requests, {self.closes} closes"
        )
        if unclaimed != self.closes:
            matched = False
            self.report(f"{unclaimed - self.closes} verdicts match no order the test sent")
        return matched


# ── Timing ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Timed:
    """An entry's hub and EA records joined by its comment, in microseconds of each process's own
    clock."""

    entry: Entry
    hub_id: int
    received: int
    written: int | None
    answered: int | None
    pass_id: int
    position: int
    read: int
    called: int
    returned: int

    @property
    def lower(self) -> int | None:
        if self.written is None:
            return None
        return (self.written - self.received) + (self.returned - self.read)

    @property
    def upper(self) -> int | None:
        if self.answered is None:
            return None
        return self.answered - self.received


def timed(entries: list[Entry], log: str) -> list[Timed]:
    hub = {}
    ea = {}
    for match in HUB_TIMING.finditer(log):
        if match.group(3) in hub:
            raise BurstFailure(f"two hub timing lines of {match.group(3)}")
        hub[match.group(3)] = match
    for match in EA_TIMING.finditer(log):
        if match.group(12) in ea:
            raise BurstFailure(f"two EA timing lines of {match.group(12)}")
        ea[match.group(12)] = match
    joined = []
    for entry in entries:
        h = hub[entry.comment]
        e = ea[entry.comment]
        if h.group(1) != e.group(1):
            raise BurstFailure(
                f"{entry.comment}: hub id {h.group(1)} at the hub, {e.group(1)} at the EA"
            )
        joined.append(
            Timed(
                entry,
                int(h.group(1)),
                int(h.group(4)),
                None if h.group(5) == "None" else int(h.group(5)),
                None if h.group(6) == "None" else int(h.group(6)),
                int(e.group(2)),
                int(e.group(3)),
                int(e.group(4)),
                int(e.group(5)),
                int(e.group(6)),
            )
        )
    return joined


def wait_for_timing(burst: Burst) -> str:
    deadline = time.monotonic() + LOG_WAIT_S
    while True:
        log = burst.logs()
        hub = {match.group(3) for match in HUB_TIMING.finditer(log)}
        ea = {match.group(12) for match in EA_TIMING.finditer(log)}
        missing = [entry.comment for entry in burst.entries if not {entry.comment} <= hub & ea]
        if not missing:
            return log
        if time.monotonic() > deadline:
            raise BurstFailure(f"no timing lines of {len(missing)} entries: {', '.join(missing)}")
        time.sleep(2)


def judge(burst: Burst, log: str) -> bool:
    """Prints every entry's bounds and every loaded entry's verdict; whether every one passed."""
    records = timed(burst.entries, log)
    inverted = [r for r in records if None not in (r.lower, r.upper) and r.lower > r.upper]
    if inverted:
        raise BurstFailure(f"inverted bounds: {', '.join(r.entry.comment for r in inverted)}")
    baselines = {}
    for symbol in burst.symbols:
        unloaded = [r for r in records if r.entry.symbol == symbol and r.entry.phase != Phase.BURST]
        if any(r.lower is None or r.upper is None for r in unloaded):
            raise BurstFailure(f"{symbol}: an unloaded entry lacks a timing record")
        baselines[symbol] = (
            statistics.median(r.lower for r in unloaded),
            statistics.median(r.upper for r in unloaded),
        )
        burst.report(
            f"baseline {symbol}: {len(unloaded)} unloaded, lower median "
            f"{baselines[symbol][0] / 1000:.3f} ms, upper median "
            f"{baselines[symbol][1] / 1000:.3f} ms"
        )
    burst.report(
        "round phase node symbol comment pass position lower_ms upper_ms native_ms excess_ms "
        "verdict"
    )
    passed = True
    for record in records:
        native = (record.returned - record.called) / 1000
        if record.entry.phase != Phase.BURST:
            burst.report(
                f"{record.entry.round} {record.entry.phase} {record.entry.node} "
                f"{record.entry.symbol} {record.entry.comment} {record.pass_id} {record.position} "
                f"{record.lower / 1000:.3f} {record.upper / 1000:.3f} {native:.3f} - baseline"
            )
        else:
            lower_median, upper_median = baselines[record.entry.symbol]
            if record.upper is not None and record.upper - lower_median <= ALLOWANCE_US:
                verdict = Verdict.PASS
            elif record.lower is not None and record.lower - upper_median > ALLOWANCE_US:
                verdict = Verdict.FAIL
            else:
                verdict = Verdict.INCONCLUSIVE
            passed = passed and verdict is Verdict.PASS
            excess = "-" if record.upper is None else f"{(record.upper - lower_median) / 1000:.3f}"
            lower = "-" if record.lower is None else f"{record.lower / 1000:.3f}"
            upper = "-" if record.upper is None else f"{record.upper / 1000:.3f}"
            burst.report(
                f"{record.entry.round} {record.entry.phase} {record.entry.node} "
                f"{record.entry.symbol} {record.entry.comment} {record.pass_id} {record.position} "
                f"{lower} {upper} {native:.3f} {excess} {verdict}"
            )
    drains = {int(m.group(1)): m for m in DRAIN_TIMING.finditer(log)}
    for round_ in range(1, burst.rounds + 1):
        loaded = [r for r in records if r.entry.round == round_ and r.entry.phase == Phase.BURST]
        passes = sorted({r.pass_id for r in loaded})
        spread = (max(r.received for r in loaded) - min(r.received for r in loaded)) / 1000
        drain = drains.get(passes[0])
        duration = (
            "-" if drain is None else f"{(int(drain.group(4)) - int(drain.group(3))) / 1000:.3f}"
        )
        burst.report(
            f"burst {round_}: passes {passes}, hub receipt spread {spread:.3f} ms, drain "
            f"{duration} ms"
        )
        if len(passes) != 1:
            burst.report(f"burst {round_}: split across {len(passes)} drains")
            passed = False
    return passed


# ── Entry point ───────────────────────────────────────────────────────────────


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"{value} is not positive")
    return value


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", type=positive, required=True, help="Consumer sessions.")
    parser.add_argument("--symbols", type=positive, required=True, help="Symbols traded.")
    parser.add_argument("--rounds", type=positive, required=True, help="Measured bursts.")
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Read the private demo connection settings. Default: .env.",
    )
    arguments = parser.parse_args()
    values = load(arguments.env_file)
    runtime = Runtime(Redactor(values))
    if shutil.which(runtime.program) is None:
        raise SystemExit("Podman is not available")
    stem = f"mt5-burst-{uuid.uuid4().hex[:12]}"
    base = f"localhost/mt5-functional:{stem}-base"
    image = f"localhost/mt5-functional:{stem}"
    container = f"{stem}-main"
    cache = Path.home() / ".cache" / "mt5-connector"
    cache.mkdir(parents=True, exist_ok=True)
    built: list[str] = []
    # Whether the login is known to hold none of the test's exposure.
    flat = True
    passed = False
    with (
        (cache / "functional.lock").open("w") as lock,
        tempfile.TemporaryDirectory(prefix="mt5-burst-") as private,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        env_file = Path(private) / ".env"
        write(env_file, values)
        burst = None
        try:
            runtime.stream(["podman", "build", "--format=docker", "-t", base, str(ROOT)])
            built.append(base)
            # The burst image: the connector's with the hub's and the EA's order timing on.
            timing = Path(private) / "timing"
            timing.mkdir()
            (timing / "Containerfile").write_text(
                f"FROM {base}\n"
                "USER root\n"
                "RUN sh /opt/mt5/order-timing.sh\n"
                "USER mt5\n"
                "ENV MT5_HUB_ORDER_TIMING=1\n"
            )
            runtime.stream(["podman", "build", "--format=docker", "-t", image, str(timing)])
            built.append(image)
            port = runtime.boot(image, container, env_file, volume="mt5-functional-main-bases")
            runtime.authorized(container, values["MT5_SERVER"])
            runtime.healthy(container, port)
            runtime.permissions(container)
            burst = Burst(
                runtime,
                container,
                port,
                values,
                nodes=arguments.nodes,
                symbols=arguments.symbols,
                rounds=arguments.rounds,
            )
            flat = False
            passed = asyncio.run(measured(burst))
            flat = True
            if not passed:
                print_decisive(burst)
        except (Exception, KeyboardInterrupt) as failure:
            print(runtime.redact(f"Burst test failed: {type(failure).__name__}: {failure}"))
            if burst is not None:
                flat = asyncio.run(cleaned(burst))
                print_decisive(burst)
        finally:
            stop_failure = None
            if burst is not None:
                try:
                    runtime.stop(container)
                except (RuntimeError, subprocess.TimeoutExpired) as failure:
                    stop_failure = failure
                try:
                    log = runtime.redact(burst.logs())
                    sources = [line for line in log.splitlines() if "transaction from:" in line]
                    print("\n".join(sources), flush=True)
                    kept = ROOT / "scripts" / stem / "container.log"
                    kept.parent.mkdir(parents=True, exist_ok=True)
                    kept.write_text(log)
                except (OSError, RuntimeError, subprocess.SubprocessError) as failure:
                    if stop_failure is None:
                        raise RuntimeError(
                            f"{container}: container log save failed; stopped container kept"
                        ) from failure
                else:
                    print(f"The container's log is kept at {kept}", flush=True)
            if flat:
                try:
                    try:
                        runtime.cleanup()
                    finally:
                        if built:
                            runtime.command("podman", "image", "rm", *reversed(built))
                finally:
                    if stop_failure is not None:
                        raise stop_failure
            else:
                print(
                    f"The login may hold the test's exposure: {container} and its logs are kept "
                    "for the operator; run nothing further on the login.",
                    flush=True,
                )
                if stop_failure is not None:
                    raise stop_failure
    if not passed:
        raise SystemExit(1)
    print("Burst test passed: every loaded entry within its unloaded baseline + 32 ms.")


def print_decisive(burst: Burst) -> None:
    decisive = [line for line in burst.logs().splitlines() if DECISIVE.search(line)]
    print(burst.runtime.redact("\n".join(decisive)), flush=True)


async def measured(burst: Burst) -> bool:
    await burst.connect()
    try:
        await burst.run()
    finally:
        await burst.disconnect()
    log = await asyncio.get_running_loop().run_in_executor(None, wait_for_timing, burst)
    hellos = len(re.findall(r"execution EA for \S+ connected", log))
    if hellos != 1 or re.search(r"execution EA for \S+ disconnected", log):
        raise BurstFailure(f"the execution EA was dropped: {hellos} hellos")
    timed_within = judge(burst, log)
    return burst.verdicts_matched() and timed_within


async def cleaned(burst: Burst) -> bool:
    """Whether the login was confirmed flat after a failure: the verdicts still in flight are let
    land for the settlement bound, then the test's positions are closed from fresh reads."""
    try:
        await burst.connect()
        try:
            await asyncio.sleep(SETTLE_SECONDS)
            await burst.flatten()
        finally:
            await burst.disconnect()
    except Exception as failure:
        print(burst.runtime.redact(f"Cleanup failed: {type(failure).__name__}: {failure}"))
        return False
    else:
        burst.report("Cleanup: the login is flat, no orders.")
        return True


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    main()
