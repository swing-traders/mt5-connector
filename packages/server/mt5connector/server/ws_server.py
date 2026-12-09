"""The hub, the one endpoint the EAs and the consumers connect to: it fans the EAs' frames out in
true UTC, routes or answers every request, and has the spawner open and close the charts in use.

State: the connections that said hello — each consumer's subscriptions, indexed by symbol and
stream, and each EA's chart role and symbol and the hold its EA-wide busy announced — and
each one's queue of frames not yet sent; the EA serving each role and symbol, and the wanted frame
last told each publisher; the spawner; the MQL5 error of the spawner's last failure to open each
chart, standing until the spawner answers that chart opened or its EA says hello; when each chart
was last in use, and when the spawner was last told to close each chart whose close is pending,
which outlives the chart's EA; the closes the re-sync owns; the UTC open of the last bar fanned out
of each series; the latest commission schedule and trading sessions relayed for each symbol; the
floors learned from ranges answers; the pending requests and clock gate; the reads cancelled, until
their EA answers the cancel, sends their last part or leaves; with order timing on, the
burst test's timing records of the orders in flight. The history re-sync record alone is persisted
on the history volume.
Nothing is replayed to a consumer that reconnects."""

import asyncio
import dataclasses
import functools
import json
import logging
import math
import os
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import timedelta
from http import HTTPMethod, HTTPStatus

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
from websockets.frames import CloseCode
from websockets.http11 import Request, Response

from mt5connector.server.commissions import (
    CommissionStore,
    RelayRefusal,
    commission_schedule,
    commissions_refusal,
)
from mt5connector.server.floors import FloorStore
from mt5connector.server.hub_gate import ClockGate
from mt5connector.server.hub_health import health
from mt5connector.server.hub_requests import Pending, Requests
from mt5connector.server.hub_resync import Resync
from mt5connector.server.hub_utc import (
    WINDOWS,
    Conversion,
    Results,
    broker_arguments,
    published,
    window_refusal,
)
from mt5connector.server.repeated_hours import RepeatedHours
from mt5connector.server.sessions import SessionStore, sessions_refusal, trading_sessions
from mt5connector.server.settings import HubSettings, read_hub_settings
from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.binary import ErrorKind
from mt5connector.server.wire.broker_clock import BrokerClock
from mt5connector.server.wire.history_wire import BAR_TIMEFRAME, Series, bar_series
from mt5connector.server.wire.push_wire import (
    CLOSE_TIMEOUT_S,
    HEALTH_PATH,
    PING_INTERVAL_S,
    PING_TIMEOUT_INTERVALS,
    ChartRole,
    ChartState,
    Stream,
    Subscription,
)

OVERFLOW = 4008
_IDLE_SWEEP_S = 5
_CLOSE_BOUND_S = 30
_HOUR_S = 3_600
# The roles one EA serves for the whole terminal, whatever its chart's symbol.
_TERMINAL_ROLES = (ChartRole.SPAWNER, ChartRole.ACCOUNT, ChartRole.EXECUTION)

logger = logging.getLogger(__name__)

ChartKey = tuple[ChartRole, str | None]
_EXECUTION = (ChartRole.EXECUTION, None)


@dataclass
class _Outbound:
    """A connection's frames not yet sent, and the task sending them in the order queued."""

    queue: asyncio.Queue
    sender: asyncio.Task


@dataclass
class _Part:
    """An answer part queued for its consumer: its write completing is half its confirmation, and a
    cancel drops it while unsent."""

    raw: bytes
    pending: Pending
    part: int
    dropped: bool = False


@dataclass
class _Notice:
    """A request's busy notice queued for its consumer: a later busy moves its end while it is
    unsent, and its bound is what is left of that end when it is sent."""

    pending: Pending
    until: float
    dropped: bool = False


@dataclass
class _Control:
    """A request's credit queued for its EA, which a cancel turns into the read's cancellation while
    it is unsent."""

    pending: Pending
    frame: binary.Receipt | binary.Cancel


@dataclass
class _Consumer:
    outbound: _Outbound
    subscriptions: set[Subscription] = field(default_factory=set)


@dataclass(frozen=True)
class _PassRead:
    symbol: str


@dataclass
class _OrderTiming:
    """The burst test's hub records of one order, in microseconds of the hub's monotonic clock:
    its consumer frame's receipt, the start of its write to the execution EA, and its answer's
    receipt."""

    hub_id: int
    symbol: str
    comment: str
    received_us: int
    written_us: int | None = None


@dataclass
class _Hold:
    """An EA-wide busy's hold: when its busy arrived, when it ends unless the EA is heard from
    first, and the future its ending or replacement completes, which wakes the keepalive to read
    the EA's hold again."""

    since: float
    until: float
    ended: asyncio.Future


@dataclass
class _Ea:
    chart_role: ChartRole
    symbol: str
    outbound: _Outbound
    hold: _Hold | None = None

    @property
    def key(self) -> tuple[ChartRole, str | None]:
        """The role and symbol served; chart control, account reads and orders are
        terminal-wide."""
        if self.chart_role in _TERMINAL_ROLES:
            return self.chart_role, None
        else:
            return self.chart_role, self.symbol


class Hub:
    """Routes each publisher's frames to their subscribers and each request to the EA serving it,
    and has the spawner keep a chart open for each role and symbol in use."""

    def __init__(self, clock: BrokerClock, settings: HubSettings) -> None:
        self._clock = clock
        self._settings = settings
        self._gate = ClockGate(
            clock,
            max_age_s=settings.clock_sample_max_age_seconds,
            check_s=settings.clock_check_seconds,
            bootstrap_s=settings.clock_bootstrap_seconds,
        )
        self._requests = Requests(expire=self._expired)
        self._cancelled: dict[int, Pending] = {}
        self._consumers: dict[object, _Consumer] = {}
        self._subscribers: dict[str | None, dict[Subscription, set[object]]] = {}
        self._eas: dict[object, _Ea] = {}
        self._served: dict[tuple[ChartRole, str | None], object] = {}
        self._told: dict[str, binary.Wanted] = {}
        self._spawner: object | None = None
        self._chart_status: binary.ChartStatus | None = None
        self._failed: dict[ChartKey, int] = {}
        self._used: dict[ChartKey, float] = {}
        self._close_sent: dict[ChartKey, float] = {}
        self._resync_closing: set[ChartKey] = set()
        self._closed_at: dict[ChartKey, float] = {}
        self._started_at = time.monotonic()
        self._bar_opens: dict[Subscription, int] = {}
        self._commissions = CommissionStore()
        self._sessions = SessionStore()
        self._floors = FloorStore()
        self._first_ticks: dict[str, int] = {}
        self._repeated_hours = RepeatedHours()
        self._closing: set[asyncio.Task] = set()
        # With order timing on, when the frame being handled was received, on the hub's monotonic
        # clock.
        self._frame_received_us = 0
        self._order_timings: dict[int, _OrderTiming] = {}
        self._resync = Resync(
            clock,
            settings,
            ready=lambda: self._gate.verification is not None and self._spawner is not None,
            release=self._resync_release,
            closed_at=lambda symbol: self._closed_at.get(
                (ChartRole.HISTORY, symbol), self._started_at
            ),
            monotonic=lambda: time.monotonic(),
            request=self._resync_request,
        )

    def _resync_release(self, symbol: str) -> bool:
        key = (ChartRole.HISTORY, symbol)
        now = time.monotonic()
        ea = self._served.get(key)
        if ea is not None:
            if not self._requests.of_ea(ea) and (
                key not in self._close_sent or now - self._close_sent[key] >= _CLOSE_BOUND_S
            ):
                self._resync_closing.add(key)
                self._close_chart(key, now)
            return False
        elif key not in self._failed and (
            key in self._used or self._in_use(key, now, include_resync=False)
        ):
            # A recorded use outlives the idle grace until the chart is closed, so a long spawner
            # outage cannot release the re-sync while its open is unanswered.
            self.use_chart(key)
            return False
        else:
            return True

    def _resync_request(self, call: calls.Call, arguments: dict) -> bool:
        """Uses the pass's history chart, sending the pass's read once its EA serves it; a failure
        to open it fails the attempt when the spawner answers it, not at the read."""
        key = (ChartRole.HISTORY, arguments["symbol"])
        if key in self._close_sent:
            if key in self._served:
                return False
            self._close_sent.pop(key, None)
            self._resync_closing.discard(key)
        if self.use_chart(key) is ChartState.PUBLISHED:
            self._send(
                _PassRead(arguments["symbol"]),
                -1,
                calls.CALLS[call],
                arguments,
                arguments["symbol"],
            )
            return True
        else:
            return False

    def start(self) -> None:
        """Arms the clock gate's bootstrap window."""
        self._gate.start()

    async def handler(self, ws) -> None:
        """Serves one connection until it closes; a frame the hub cannot handle is answered with a
        refusal and closes it."""
        keepalive = asyncio.create_task(self._keepalive(ws))
        try:
            async for raw in ws:
                self._on_frame(ws, raw)
        except ConnectionClosed as closed:
            logger.info("connection %s closed: %s", ws.remote_address, closed)
        except Exception as failure:
            logger.warning(
                "closing connection %s on a frame the hub cannot handle: %s",
                ws.remote_address,
                failure,
            )
            await self._refuse(ws, str(failure))
        finally:
            keepalive.cancel()
            self._drop(ws)

    async def process_request(self, connection, request: Request) -> Response | None:
        """Answers /health over plain HTTP; any other request goes on to the WebSocket handshake."""
        if request.path == HEALTH_PATH and request.method == HTTPMethod.GET:
            labels = {ws: (ea.chart_role.value, ea.symbol) for ws, ea in self._eas.items()}
            status, body = health(
                self._gate,
                self._spawner is not None,
                (ChartRole.ACCOUNT, None) in self._served,
                _EXECUTION in self._served,
                self._requests.all(),
                labels,
                self._chart_status,
            )
            return _json(connection, status, body)
        elif request.path == HEALTH_PATH:
            message = f"{request.method} is not GET"
            return _json(connection, HTTPStatus.METHOD_NOT_ALLOWED, {"ok": False, "error": message})
        else:
            return None

    def use_chart(self, key: ChartKey) -> ChartState:
        """Records a use of the chart of a role and symbol, and while no EA serves it sends the
        spawner its open; failed while the spawner's last answer for it is a failure."""
        self._used[key] = time.monotonic()
        if key in self._served:
            return ChartState.PUBLISHED
        else:
            self._request_chart(key)
            if key in self._failed:
                return ChartState.FAILED
            else:
                return ChartState.REQUESTED

    def close_idle_charts(self) -> None:
        """Sends again the open of each chart in use that no EA serves, closes idle symbol charts
        and withdraws their unused opens, and renews pending closes past their bound; the spawner,
        account and execution charts stay open, and the account and execution charts are in use
        while a spawner is connected. A running re-sync's history chart opens only through the
        re-sync's own uses."""
        self._finish_resync_closes()
        now = time.monotonic()
        # The spawner is read per key: a close that overflows its queue drops it mid-sweep.
        for key, sent in list(self._close_sent.items()):
            if (
                self._spawner is not None
                and key not in self._resync_closing
                and now - sent >= _CLOSE_BOUND_S
            ):
                if key not in self._served or self._in_use(key, now):
                    del self._close_sent[key]
                else:
                    chart_role, symbol = key
                    logger.warning(
                        "the %s chart of %s neither closed nor was kept within %d s: closing it "
                        "again",
                        chart_role,
                        symbol,
                        _CLOSE_BOUND_S,
                    )
                    self._close_chart(key, now)
        for key in sorted(
            self._served.keys() | self._used.keys() | {(ChartRole.ACCOUNT, None), _EXECUTION},
            key=str,
        ):
            chart_role, symbol = key
            if self._spawner is None or key in self._close_sent:
                pass
            elif chart_role in (ChartRole.ACCOUNT, ChartRole.EXECUTION) or self._in_use(key, now):
                if key not in self._served and not (
                    chart_role is ChartRole.HISTORY and self._resync.running(symbol)
                ):
                    self._request_chart(key)
            elif chart_role not in _TERMINAL_ROLES:
                if key in self._served:
                    logger.info(
                        "the %s chart of %s out of use for %d s: closing it",
                        chart_role,
                        symbol,
                        self._settings.chart_idle_seconds,
                    )
                else:
                    logger.info(
                        "the %s chart of %s, asked for and never served, out of use for %d s: "
                        "closing it and withdrawing the request",
                        chart_role,
                        symbol,
                        self._settings.chart_idle_seconds,
                    )
                self._close_chart(key, now)

    # ── Frames ────────────────────────────────────────────────────────────────

    def _on_frame(self, ws, raw: str | bytes) -> None:
        if self._settings.order_timing:
            self._frame_received_us = _monotonic_us()
        if isinstance(raw, str):
            raise ValueError("a text frame")
        elif ws in self._eas:
            self._decoded(ws, raw, binary.Sender.EA)
        elif ws in self._consumers:
            self._decoded(ws, raw, binary.Sender.ADAPTER)
        else:
            self._hello(ws, binary.decode_hello(raw))

    def _decoded(self, ws, raw: bytes, sender: binary.Sender) -> None:
        try:
            frame = binary.decode(raw, sender)
        except binary.UnknownKind as unknown:
            logger.info("skipping a frame from %s: %s", ws.remote_address, unknown)
        else:
            if sender is binary.Sender.EA:
                self._on_ea_frame(ws, self._eas[ws], frame)
            else:
                self._on_consumer_frame(ws, self._consumers[ws], frame)

    def _hello(self, ws, hello: binary.AdapterHello | binary.EaHello) -> None:
        self._finish_resync_closes()
        if isinstance(hello, binary.EaHello):
            ea = _Ea(hello.chart_role, hello.symbol, self._outbound(ws))
            self._eas[ws] = ea
            self._ea_hello(ws, ea)
        else:
            logger.info("consumer connected: %s", ws.remote_address)
            self._consumers[ws] = _Consumer(self._outbound(ws))

    def _ea_hello(self, ws, ea: _Ea) -> None:
        """Takes an EA as the one serving its role and symbol, and as the spawner when its role is;
        an EA for a role and symbol another EA serves is told it is a duplicate and closed."""
        holder = self._served.get(ea.key)
        if holder is not None:
            logger.warning(
                "refusing a second %s EA for %s from %s: %s serves it",
                ea.chart_role,
                ea.symbol,
                ws.remote_address,
                holder.remote_address,
            )
            self._to_ea(ws, binary.Duplicate(ea.chart_role, ea.symbol))
            self._close_later(ws, CloseCode.NORMAL_CLOSURE, "duplicate")
        else:
            logger.info("%s EA for %s connected: %s", ea.chart_role, ea.symbol, ws.remote_address)
            self._served[ea.key] = ws
            if ea.chart_role is ChartRole.SPAWNER:
                self._spawner = ws
                for key in list(self._close_sent):
                    if key not in self._resync_closing:
                        del self._close_sent[key]
                for key in ((ChartRole.ACCOUNT, None), _EXECUTION):
                    if key not in self._served:
                        self._request_chart(key)
            else:
                self._failed.pop(ea.key, None)
                # The terminal drops a closing chart's EA's socket before it unloads the EA, which
                # says hello again in between: that hello is no use.
                if ea.key not in self._close_sent:
                    self._used[ea.key] = time.monotonic()
                    if ea.chart_role is ChartRole.HISTORY:
                        self._resync.hello(ea.symbol, int(time.time()))
                elif ea.chart_role is ChartRole.HISTORY:
                    self._resync.closing_hello(ea.symbol)
            if ea.chart_role is ChartRole.PUBLISHER:
                self._told[ea.symbol] = self._wanted(ea.symbol)
                self._to_ea(ws, self._told[ea.symbol])

    def _on_ea_frame(self, ws, ea: _Ea, frame: binary.Frame) -> None:
        """Takes a frame from an EA, by what its role sends; a refused duplicate's frames are
        dropped silently."""
        serving = self._served.get(ea.key) is ws
        publisher = ea.chart_role is ChartRole.PUBLISHER
        spawner = ea.chart_role is ChartRole.SPAWNER
        execution = ea.chart_role is ChartRole.EXECUTION
        if isinstance(frame, binary.TradeTransaction) and self._settings.order_timing:
            self._transaction_received(ws, ea, frame, serving)
        self._end_hold(ws, ea)
        if isinstance(frame, binary.EaHello):
            raise ValueError(f"a second hello from the {ea.chart_role} EA for {ea.symbol}")
        elif not serving:
            pass
        elif isinstance(frame, binary.Answer):
            self._answer(ws, ea, frame)
        elif isinstance(frame, binary.Busy):
            self._busy(ws, ea, frame)
        elif isinstance(frame, binary.Ticks | binary.RatesBar) and publisher:
            self._publish(ea, frame)
        elif isinstance(frame, binary.TradeTransaction) and execution:
            self._publish(ea, frame)
        elif isinstance(frame, binary.ServerTime):
            self._server_time(ea, frame)
        elif isinstance(frame, binary.ChartStatus) and spawner:
            self._chart_status = frame
        elif isinstance(frame, binary.Commissions) and publisher:
            self._relayed_commissions(ea, frame)
        elif isinstance(frame, binary.Sessions) and publisher:
            self._relayed_sessions(ea, frame)
        elif (
            isinstance(frame, binary.ChartOpened | binary.ChartFailed | binary.ChartKept)
            and spawner
        ):
            self._chart_answer(frame)
        else:
            raise ValueError(f"a {type(frame).__name__} frame from a {ea.chart_role} EA")

    def _on_consumer_frame(self, ws, consumer: _Consumer, frame: binary.Frame) -> None:
        if isinstance(frame, binary.AdapterHello):
            raise ValueError("a second hello from a consumer")
        elif isinstance(frame, binary.Subscribe | binary.Unsubscribe):
            self._op(ws, consumer, frame)
        elif isinstance(frame, binary.Receipt):
            self._receipt(ws, frame)
        elif isinstance(frame, binary.Cancel):
            self._cancel_read(ws, frame)
        else:
            self._request(ws, frame)

    def _op(self, ws, consumer: _Consumer, frame: binary.Subscribe | binary.Unsubscribe) -> None:
        """Applies a consumer's subscribe or unsubscribe and queues its ack ahead of any frame the
        change routes to it; a subscription to a symbol no publisher serves requests its chart."""
        if isinstance(frame, binary.Subscribe):
            consumer.subscriptions.add(frame.subscription)
            streams = self._subscribers.setdefault(frame.subscription.symbol, {})
            streams.setdefault(frame.subscription, set()).add(ws)
        elif frame.subscription in consumer.subscriptions:
            consumer.subscriptions.remove(frame.subscription)
            self._forget_subscriber(ws, frame.subscription)
        self._mark_used([frame.subscription])
        if self._enqueue(ws, consumer, binary.encode(binary.Ack(frame.op_id))):
            if frame.subscription.symbol is not None:
                self._tell_publisher(frame.subscription.symbol)
            if isinstance(frame, binary.Subscribe) and frame.subscription.symbol is not None:
                key = (ChartRole.PUBLISHER, frame.subscription.symbol)
                if key not in self._served:
                    self._request_chart(key)

    def _forget_subscriber(self, ws, subscription: Subscription) -> None:
        streams = self._subscribers[subscription.symbol]
        subscribers = streams[subscription]
        subscribers.remove(ws)
        if not subscribers:
            del streams[subscription]
        if not streams:
            del self._subscribers[subscription.symbol]

    # ── Streams ───────────────────────────────────────────────────────────────

    def _publish(
        self, ea: _Ea, frame: binary.Ticks | binary.RatesBar | binary.TradeTransaction
    ) -> None:
        """Fans a frame out to the consumers subscribed to it when the EA may send it: a publisher's
        of its own symbol, or the execution EA's transaction of any symbol or none."""
        passed = published(frame, self._clock, self._repeated_hours)
        own = ea.chart_role is ChartRole.PUBLISHER and passed.symbol == ea.symbol
        if not (own or ea.chart_role is ChartRole.EXECUTION):
            logger.warning(
                "dropping a %s frame for %r from the %s EA for %s",
                type(frame).__name__,
                passed.symbol,
                ea.chart_role,
                ea.symbol,
            )
        elif isinstance(frame, binary.RatesBar):
            self._publish_bar(passed.subscription, passed.frame, frame.rates["time"])
        else:
            self._fan_out(passed.subscription, binary.encode(passed.frame))

    def _publish_bar(self, subscription: Subscription, bar: binary.Bar, broker_open: int) -> None:
        """Fans a bar out unless the last bar of its series fanned out opened at the same true-UTC
        second; that first bar keeps the period, as a history read answers it."""
        opened = bar.bar["time"]
        if self._bar_opens.get(subscription) == opened:
            self._repeated_hours.warn_dropped_bar(
                binary.FrameKind.BAR.name.lower(), "time", broker_open, broker_open // _HOUR_S
            )
        else:
            self._bar_opens[subscription] = opened
            self._fan_out(subscription, binary.encode(bar))

    def _fan_out(self, subscription: Subscription, raw: bytes) -> None:
        subscribers = self._subscribers.get(subscription.symbol, {}).get(subscription, set())
        for ws in list(subscribers):
            # An overflow can drop another listener through its EA's pending requests.
            consumer = self._consumers.get(ws)
            if consumer is not None:
                self._enqueue(ws, consumer, raw)

    def _tell_publisher(self, symbol: str) -> None:
        """Tells a publisher its symbol's wanted frame when it differs from the one last told."""
        ws = self._served.get((ChartRole.PUBLISHER, symbol))
        if ws is not None:
            wanted = self._wanted(symbol)
            if wanted != self._told[symbol]:
                self._told[symbol] = wanted
                self._to_ea(ws, wanted)

    def _wanted(self, symbol: str) -> binary.Wanted:
        """Whether some consumer subscribes to the symbol's ticks, and the timeframes whose bars
        some consumer subscribes to."""
        ticks = False
        timeframes = set()
        for item in self._subscribers.get(symbol, {}):
            if item.stream is Stream.TICKS:
                ticks = True
            elif item.stream is Stream.BARS:
                timeframes.add(BAR_TIMEFRAME[item.timeframe])
        return binary.Wanted(symbol, ticks, tuple(sorted(timeframes)))

    # ── Relays ────────────────────────────────────────────────────────────────

    def _server_time(self, ea: _Ea, frame: binary.ServerTime) -> None:
        """Takes a serving EA's server-time sample naming its own symbol into the gate."""
        if frame.symbol == ea.symbol:
            self._gate.write(frame)
        else:
            logger.warning(
                "dropping a server-time sample for %r from the %s for %s",
                frame.symbol,
                ea.chart_role,
                ea.symbol,
            )

    def _relayed_commissions(self, ea: _Ea, frame: binary.Commissions) -> None:
        """Keeps a publisher's commission schedule under its own symbol, or the reason it is
        refused."""
        refusal = commissions_refusal(frame, ea.symbol)
        if refusal is None:
            self._commissions.write(ea.symbol, commission_schedule(frame.schedule))
        else:
            logger.warning("refusing the commission schedule for %s: %s", ea.symbol, refusal)
            self._commissions.write(ea.symbol, RelayRefusal(refusal))

    def _relayed_sessions(self, ea: _Ea, frame: binary.Sessions) -> None:
        """Keeps a publisher's trading sessions under its own symbol, or the reason they are
        refused."""
        refusal = sessions_refusal(frame, ea.symbol)
        if refusal is None:
            self._sessions.write(ea.symbol, trading_sessions(frame.sessions))
        else:
            logger.warning("refusing the trading sessions for %s: %s", ea.symbol, refusal)
            self._sessions.write(ea.symbol, RelayRefusal(refusal))

    # ── Charts ────────────────────────────────────────────────────────────────

    def _chart_answer(
        self, frame: binary.ChartOpened | binary.ChartFailed | binary.ChartKept
    ) -> None:
        """Takes the spawner's answer to an open_chart or a close_chart: clears or records the
        failure to open a chart, or counts a chart it kept open in use for another idle period."""
        if frame.chart_role in _TERMINAL_ROLES:
            key = (frame.chart_role, None)
        else:
            key = (frame.chart_role, frame.symbol)
        if isinstance(frame, binary.ChartOpened):
            logger.info("the spawner opened the %s chart of %s", frame.chart_role, frame.symbol)
            self._failed.pop(key, None)
        elif isinstance(frame, binary.ChartFailed):
            logger.warning(
                "the spawner cannot open the %s chart of %s: MQL5 error %d (chart status %s)",
                frame.chart_role,
                frame.symbol,
                frame.error,
                self._chart_status,
            )
            self._failed[key] = frame.error
            if frame.chart_role is ChartRole.HISTORY:
                for pending in self._requests.all():
                    if isinstance(pending.consumer, _PassRead) and pending.symbol == frame.symbol:
                        self._requests.remove(pending)
                self._resync.chart_failed(frame.symbol, frame.error, int(time.time()))
        else:
            logger.info(
                "the spawner keeps the %s chart of %s open: %d positions, %d pending orders",
                frame.chart_role,
                frame.symbol,
                frame.positions,
                frame.orders,
            )
            self._used[key] = time.monotonic()
            if key in self._close_sent:
                logger.info("chart close answered: %s %s", frame.chart_role, frame.symbol)
            self._close_sent.pop(key, None)
            self._resync_closing.discard(key)

    def _close_chart(self, key: ChartKey, now: float) -> None:
        # Recorded first: a send that overflows the spawner's queue drops it, clearing every close.
        self._close_sent[key] = now
        # A closed chart's earlier uses leave the idle sweep nothing to send or withdraw.
        self._used.pop(key, None)
        logger.info("chart close pending: %s %s", *key)
        self._to_ea(self._spawner, binary.CloseChart(*key))

    def _request_chart(self, key: ChartKey) -> None:
        """Sends the spawner the chart's open while a spawner is connected; the spawner merges a
        repeat with the open it has queued."""
        if self._spawner is not None:
            chart_role, symbol = key
            if chart_role in _TERMINAL_ROLES:
                symbol = self._eas[self._spawner].symbol
            logger.info("chart open sent: %s %s", chart_role, symbol)
            self._to_ea(self._spawner, binary.OpenChart(chart_role, symbol))

    def _finish_resync_closes(self) -> None:
        for key in list(self._resync_closing):
            if not self._resync.running(key[1]):
                self._close_sent.pop(key, None)
                self._resync_closing.remove(key)

    def _in_use(self, key: ChartKey, now: float, *, include_resync: bool = True) -> bool:
        """Whether subscriptions, requests, downloads, re-syncs or the idle grace hold a chart."""
        chart_role, symbol = key
        subscribed = chart_role is ChartRole.PUBLISHER and bool(self._subscribers.get(symbol))
        ea = self._served.get(key)
        waited_on = ea is not None and len(self._requests.of_ea(ea)) > 0
        downloading = chart_role is ChartRole.HISTORY and self._resync.first_download_running(
            symbol
        )
        resyncing = (
            include_resync and chart_role is ChartRole.HISTORY and self._resync.running(symbol)
        )
        recent = now - self._used.get(key, -math.inf) < self._settings.chart_idle_seconds
        return subscribed or waited_on or downloading or resyncing or recent

    def _mark_used(self, subscriptions: Iterable[Subscription]) -> None:
        now = time.monotonic()
        for item in subscriptions:
            if item.symbol is not None:
                self._used[(ChartRole.PUBLISHER, item.symbol)] = now

    # ── Requests ──────────────────────────────────────────────────────────────

    def _request(self, ws, frame: binary.Request) -> None:
        """Routes a consumer's request: answered at once while the gate is shut, at the pending
        bound, for an invalid window and with no EA to serve it; answered by the hub for a call it
        serves; else sent to the EA of its call's role and symbol."""
        try:
            call = calls.Call(frame.call)
        except ValueError:
            raise ValueError(f"request {frame.request_id}: unknown call {frame.call}") from None
        row = calls.CALLS[call]
        arguments = calls.decode_arguments(row, frame)
        symbol = calls.routed_symbol(row, arguments)
        source = arguments.pop("source", calls.Source.SERVER_SYNCED)
        if row.shape is calls.Shape.RATES:
            bar_series(arguments["timeframe"])
        if self._gate.verification is None:
            message = "the broker clock is not verified"
            if row.wait is calls.Wait.COMMAND:
                self.use_chart(_EXECUTION)
                self._error(ws, frame.request_id, 0, ErrorKind.NOT_SERVED, message)
            else:
                self._deferred(ws, frame.request_id, ErrorKind.NOT_READY, message)
        elif self._requests.asked_by(ws) >= self._settings.pending_bound:
            message = f"{self._settings.pending_bound} requests pending"
            self._error(ws, frame.request_id, 0, ErrorKind.OVERFLOW, message)
        elif row.wait is calls.Wait.HISTORY and (
            reason := self._resync.unsettled(
                symbol, int(time.time()), source, first_tick=self._first_ticks.get(symbol, 0)
            )
        ):
            self._deferred(ws, frame.request_id, ErrorKind.SYNCING, reason)
        elif row.wait is calls.Wait.HISTORY and (ChartRole.HISTORY, symbol) in self._resync_closing:
            message = f"the history chart of {symbol} is closing for its re-sync"
            self._deferred(ws, frame.request_id, ErrorKind.SYNCING, message)
        elif call is calls.Call.COMMISSION_SCHEDULE:
            self._relay_read(ws, frame.request_id, row, arguments["symbol"], self._commissions)
        elif call is calls.Call.TRADING_SESSIONS:
            self._relay_read(ws, frame.request_id, row, arguments["symbol"], self._sessions)
        elif call in WINDOWS:
            self._window_read(ws, frame.request_id, row, arguments, source)
        else:
            self._send(ws, frame.request_id, row, arguments, symbol, source)

    def _window_read(
        self,
        ws,
        client_id: int,
        row: calls.Row,
        arguments: dict[str, object],
        source: calls.Source = calls.Source.SERVER_SYNCED,
    ) -> None:
        """Sends a range read to its EA, or answers it invalid_window when its true-UTC window
        starts after it ends or after the terminal's time."""
        refusal = window_refusal(arguments, self._gate.terminal_time())
        if refusal is None:
            symbol = calls.routed_symbol(row, arguments)
            self._send(ws, client_id, row, arguments, symbol, source)
        else:
            self._error(ws, client_id, 0, ErrorKind.INVALID_WINDOW, refusal)

    def _send(
        self,
        ws,
        client_id: int,
        row: calls.Row,
        arguments: dict[str, object],
        symbol: str | None,
        source: calls.Source = calls.Source.SERVER_SYNCED,
    ) -> None:
        """Sends a request to the EA serving its role and symbol, every order intent and outcome
        read to the execution EA whatever the symbol's publisher; with none, has the spawner open
        its chart and defers a read or refuses a command. A command to an EA under an EA-wide hold
        is refused, never held."""
        if row.role is ChartRole.ACCOUNT and symbol is not None:
            key = (ChartRole.PUBLISHER, symbol)
        elif row.role is ChartRole.EXECUTION:
            key = _EXECUTION
        else:
            key = (row.role, symbol)
        state = self.use_chart(key)
        ea = self._served.get(key)
        if (
            ea is not None
            and row.wait is calls.Wait.COMMAND
            and self._eas[ea].hold is not None
            and self._eas[ea].hold.until > time.monotonic()
        ):
            message = f"the {key[0]} EA is busy"
            self._error(ws, client_id, 0, ErrorKind.NOT_SERVED, message)
        elif (
            ea is not None and self._eas[ea].outbound.queue.qsize() < self._settings.ea_queue_bound
        ):
            results = Results(row, arguments, self._clock, self._repeated_hours)
            pending = self._requests.add(ws, client_id, row, symbol, ea, results)
            if row.wait is calls.Wait.HISTORY and not isinstance(ws, _PassRead):
                pending.first_download = self._resync.join_first_download(symbol)
            pending.source = source
            if row.wait is calls.Wait.COMMAND and self._settings.order_timing:
                self._order_timings[pending.hub_id] = _OrderTiming(
                    pending.hub_id,
                    symbol,
                    arguments.get("comment", ""),
                    self._frame_received_us,
                )
            count, body = calls.encode_arguments(row, broker_arguments(row, arguments, self._clock))
            self._to_ea(ea, binary.Request(pending.hub_id, row.call, count, body))
            hold = self._eas[ea].hold
            if hold is not None and hold.until > time.monotonic():
                self._hold(pending, hold.until)
        elif ea is not None:
            message = f"{self._settings.ea_queue_bound} frames queued for the EA"
            self._error(ws, client_id, 0, ErrorKind.OVERFLOW, message)
        elif state is ChartState.FAILED:
            self._chart_failed(ws, client_id, key, row.wait)
        elif key[0] is ChartRole.ACCOUNT:
            self._deferred(ws, client_id, ErrorKind.NO_PUBLISHER, "no account EA is connected")
        elif key[0] is ChartRole.EXECUTION and row.wait is calls.Wait.COMMAND:
            message = "no execution EA is connected; chart requested"
            self._error(ws, client_id, 0, ErrorKind.NOT_SERVED, message)
        elif key[0] is ChartRole.EXECUTION:
            message = "no execution EA is connected; chart requested"
            self._deferred(ws, client_id, ErrorKind.NO_PUBLISHER, message)
        else:
            message = f"no {key[0]} EA for {symbol}; chart requested"
            self._deferred(ws, client_id, ErrorKind.NO_PUBLISHER, message)

    def _relay_read(
        self,
        ws,
        client_id: int,
        row: calls.Row,
        symbol: str,
        store: CommissionStore | SessionStore,
    ) -> None:
        """Answers a commission schedule or trading sessions read from the latest relay for its
        symbol, deferring it while no publisher serves the symbol or none was relayed."""
        key = (ChartRole.PUBLISHER, symbol)
        state = self.use_chart(key)
        relay = store.read(symbol)
        if state is ChartState.REQUESTED:
            message = f"no publisher for {symbol}; chart requested"
            self._deferred(ws, client_id, ErrorKind.NO_PUBLISHER, message)
        elif state is ChartState.FAILED:
            self._chart_failed(ws, client_id, key, row.wait)
        elif relay is None:
            message = f"no {row.call.name.lower()} relayed for {symbol}"
            self._deferred(ws, client_id, ErrorKind.SYNCING, message)
        elif isinstance(relay, RelayRefusal):
            message = f"the {row.call.name.lower()} relay for {symbol} was refused: {relay.reason}"
            self._error(ws, client_id, 0, ErrorKind.EA_ERROR, message)
        else:
            count, result = calls.write_result(row, dataclasses.asdict(relay))
            self._to_consumer(ws, binary.Answer(client_id, 0, True, 0, count, result))

    def _answer(self, ws, ea: _Ea, answer: binary.Answer) -> None:
        """Passes an EA's answer part on to the consumer that asked, its results in true UTC, and
        suspends the request's deadline until the part is confirmed; a part for a request not
        pending on this EA is dropped, with a warning unless it crossed the read's cancel, and a
        part sent before the one ahead of it is confirmed, or a `cancelled` answer to a read not
        cancelled, is a frame the hub cannot handle. Conversion stays on the hub loop: each EA
        result part is bounded by calls.PART_BYTES."""
        pending = self._requests.get(ws, answer.request_id)
        cancelled = self._cancelled.get(answer.request_id)
        if cancelled is not None and cancelled.ea is ws:
            logger.debug(
                "dropping an answer to request %d from the %s EA for %s: its read was cancelled",
                answer.request_id,
                ea.chart_role,
                ea.symbol,
            )
            self._crossed(cancelled, answer)
        elif answer.error is not None and answer.error.kind is ErrorKind.CANCELLED:
            raise ValueError(f"a cancelled answer to request {answer.request_id}, not cancelled")
        elif pending is None:
            logger.warning(
                "dropping an answer to request %d from the %s EA for %s: none is pending",
                answer.request_id,
                ea.chart_role,
                ea.symbol,
            )
        elif pending.held is not None:
            raise ValueError(
                f"part {answer.part} of the answer to request {answer.request_id} before part "
                f"{pending.held} was confirmed"
            )
        elif answer.error is not None:
            if pending.first_download:
                self._resync.end_first_download(
                    pending.symbol, syncing=answer.error.kind is ErrorKind.SYNCING
                )
            self._requests.remove(pending)
            passed = dataclasses.replace(
                answer, request_id=pending.client_id, part=pending.next_part
            )
            self._to_consumer(pending.consumer, passed)
            if self._settings.order_timing:
                self._order_ended(pending.hub_id, answered=True)
        elif answer.part != pending.next_part:
            raise ValueError(
                f"part {answer.part} of the answer to request {answer.request_id}, "
                f"not {pending.next_part}"
            )
        else:
            # Composed before the request leaves: a part the hub cannot pass on refuses its EA, and
            # the request, still pending on it, is answered ea_gone.
            value = calls.read_ea_result(pending.served, answer)
            if pending.first_download:
                self._resync.first_download(
                    pending.symbol,
                    int(time.time()),
                    has_ticks=pending.served.shape is not calls.Shape.RANGES
                    or value.first_tick != 0,
                )
                pending.first_download = False
            if pending.served.shape is calls.Shape.RANGES:
                passed = self._measured(pending, answer, value)
            else:
                count, result = calls.write_result(pending.served, pending.results.part(value))
                passed = binary.Answer(
                    pending.client_id, answer.part, answer.last, answer.last_error, count, result
                )
            if (
                pending.served.wait is calls.Wait.HISTORY
                and pending.source is calls.Source.TERMINAL
                and passed.error is None
            ):
                self._resync.terminal_read(pending.symbol)
            pending.next_part += 1
            if passed.error is not None:
                self._requests.remove(pending)
                self._to_consumer(pending.consumer, passed)
            else:
                self._requests.suspend(pending)
                pending.held = answer.part
                pending.produced = answer.last
                self._pass_part(pending, passed)
            if answer.last and self._settings.order_timing:
                self._order_ended(pending.hub_id, answered=True)

    def _crossed(self, pending: Pending, answer: binary.Answer) -> None:
        """Takes an EA's answer to a read it was told is cancelled, passing nothing on: a part
        crossing the cancel gives the hub what it tells the hub itself, the end of the symbol's
        first download and a ranges answer's floors, and its last part or the `cancelled` answer
        ends the read."""
        if answer.error is not None:
            del self._cancelled[pending.hub_id]
            if pending.first_download:
                self._resync.end_first_download(
                    pending.symbol, syncing=answer.error.kind is ErrorKind.SYNCING
                )
        else:
            if answer.last:
                del self._cancelled[pending.hub_id]
            value = calls.read_ea_result(pending.served, answer)
            if pending.first_download:
                self._resync.first_download(
                    pending.symbol,
                    int(time.time()),
                    has_ticks=pending.served.shape is not calls.Shape.RANGES
                    or value.first_tick != 0,
                )
                pending.first_download = False
            if pending.served.shape is calls.Shape.RANGES:
                self._keep_floors(pending.symbol, value)

    def _pass_part(self, pending: Pending, passed: binary.Answer) -> None:
        """Queues a result part for the request's consumer; the re-sync takes its part at once, and
        a part with no consumer left to take it is confirmed at once."""
        consumer = self._consumers.get(pending.consumer)
        if isinstance(pending.consumer, _PassRead):
            self._resync.answer(pending.consumer.symbol, passed, int(time.time()))
            pending.written = True
            pending.received = True
            self._confirmed(pending)
        elif consumer is None:
            pending.written = True
            pending.received = True
            self._confirmed(pending)
        else:
            queued = _Part(binary.encode(passed), pending, passed.part)
            if self._enqueue(pending.consumer, consumer, queued):
                pending.queued = queued

    def _written(self, queued: _Part) -> None:
        pending = queued.pending
        if self._requests.is_pending(pending) and pending.held == queued.part:
            pending.written = True
            if pending.received:
                self._confirmed(pending)

    def _receipt(self, ws, receipt: binary.Receipt) -> None:
        """Takes a consumer's receipt of the part of its request awaiting confirmation; a receipt
        repeated or for a request no longer pending is dropped, and one for a part not yet passed
        on is a frame the hub cannot handle."""
        pending = self._requests.asked(ws, receipt.request_id)
        if pending is None:
            logger.debug(
                "dropping a receipt for request %d from %s: none is pending",
                receipt.request_id,
                ws.remote_address,
            )
        elif pending.held == receipt.part and not pending.received:
            pending.received = True
            if pending.written:
                self._confirmed(pending)
        elif receipt.part >= pending.next_part:
            raise ValueError(
                f"a receipt of part {receipt.part} of request {receipt.request_id}, which was not "
                "passed on"
            )
        else:
            logger.debug(
                "dropping a repeated receipt of part %d of request %d from %s",
                receipt.part,
                receipt.request_id,
                ws.remote_address,
            )

    def _confirmed(self, pending: Pending) -> None:
        """Settles a request whose last part is confirmed; for any other part, sends its EA the
        credit for the next one and arms its deadline again, held to its EA's hold while one
        stands."""
        part = pending.held
        pending.held = None
        pending.written = False
        pending.received = False
        if pending.produced:
            self._requests.remove(pending)
        else:
            self._requests.release(pending)
            pending.control = _Control(pending, binary.Receipt(pending.hub_id, part))
            self._to_ea(pending.ea, pending.control)
            ea = self._eas.get(pending.ea)
            if (
                self._requests.is_pending(pending)
                and ea.hold is not None
                and ea.hold.until > time.monotonic()
            ):
                self._hold(pending, ea.hold.until)

    def _cancel_read(self, ws, cancel: binary.Cancel) -> None:
        """Cancels a consumer's read; a cancel of a request no longer pending is dropped, and one of
        a command is a frame the hub cannot handle."""
        pending = self._requests.asked(ws, cancel.request_id)
        if pending is None:
            logger.debug(
                "dropping a cancel of request %d from %s: none is pending",
                cancel.request_id,
                ws.remote_address,
            )
        elif pending.served.wait is calls.Wait.COMMAND:
            raise ValueError(f"a cancel of request {cancel.request_id}, a command")
        else:
            self._cancel(pending)

    def _cancel(self, pending: Pending) -> None:
        """Settles a read with no answer: its part and busy notice still unsent are dropped, a write
        already started finishes, and an EA still producing it is told once, by its credit still
        unsent turned into the cancel; the read is held until the EA's answer to the cancel or
        its last part, which ends any first download it joined."""
        if pending.queued is not None:
            pending.queued.dropped = True
        if pending.notice is not None:
            pending.notice.dropped = True
        self._requests.remove(pending)
        if not pending.produced and pending.ea in self._eas:
            self._cancelled[pending.hub_id] = pending
            if pending.control is not None:
                pending.control.frame = binary.Cancel(pending.hub_id)
            else:
                self._to_ea(pending.ea, binary.Cancel(pending.hub_id))
        elif pending.first_download:
            self._resync.end_first_download(pending.symbol)

    def _busy(self, ws, ea: _Ea, busy: binary.Busy) -> None:
        """Moves a request's deadline and its EA's keepalive tolerance to the busy's bound, and
        tells the consumer that asked; an EA-wide busy holds every request pending on the EA, and
        any sent to it, until its next frame or the bound with the margin passes."""
        if busy.request_id == calls.EA_BUSY_ID:
            now = time.monotonic()
            ea.hold = _Hold(
                now,
                now + busy.bound_s + calls.BUSY_MARGIN_S,
                asyncio.get_running_loop().create_future(),
            )
            logger.debug(
                "the %s EA for %s is busy for up to %d s", ea.chart_role, ea.symbol, busy.bound_s
            )
            # A request whose part awaits confirmation waits on its consumer, not on the EA.
            for pending in self._requests.of_ea(ws):
                if pending.held is None:
                    self._hold(pending, ea.hold.until)
        else:
            pending = self._requests.get(ws, busy.request_id)
            if (
                pending is None
                and busy.request_id in self._cancelled
                and self._cancelled[busy.request_id].ea is ws
            ):
                pass
            elif pending is None:
                logger.warning(
                    "dropping a busy for request %d from the %s EA for %s: none is pending",
                    busy.request_id,
                    ea.chart_role,
                    ea.symbol,
                )
            else:
                self._requests.busy(pending, busy.bound_s)
                self._notify(pending, pending.busy_until)

    def _end_hold(self, ws, ea: _Ea) -> None:
        """Ends the EA's hold, if any: each request it still produces and no part of which awaits
        confirmation waits its call's deadline from now. An EA sends nothing and answers no ping
        while inside an MT5 call, so any frame or pong from it shows the call returned."""
        if ea.hold is not None:
            ea.hold.ended.set_result(None)
            ea.hold = None
            for pending in self._requests.of_ea(ws):
                if pending.held is None:
                    self._requests.release(pending)

    def _ponged(self, ws, pong: asyncio.Future, pinged: float) -> None:
        """Ends the hold of an EA whose pong arrived after the hold's busy; the pong's callback can
        run after a busy that followed it, so its arrival is reckoned from the ping and its
        latency."""
        ea = self._eas.get(ws)
        if (
            ea is not None
            and ea.hold is not None
            and not pong.cancelled()
            and pong.exception() is None
            and pinged + pong.result() > ea.hold.since
        ):
            self._end_hold(ws, ea)

    def _hold(self, pending: Pending, until: float) -> None:
        self._requests.hold(pending, until)
        self._notify(pending, until)

    def _notify(self, pending: Pending, until: float) -> None:
        """Tells the request's consumer it waits until `until`, through the one busy notice the
        request may have queued."""
        consumer = self._consumers.get(pending.consumer)
        if pending.notice is not None:
            pending.notice.until = until
        elif consumer is not None:
            notice = _Notice(pending, until)
            if self._enqueue(pending.consumer, consumer, notice):
                pending.notice = notice

    def _expired(self, pending: Pending) -> None:
        if pending.first_download:
            self._resync.end_first_download(pending.symbol)
        ea = self._eas[pending.ea]
        logger.error(
            "request %d, %s, to the %s EA for %s went past its deadline unanswered",
            pending.hub_id,
            pending.served.call.name.lower(),
            ea.chart_role,
            ea.symbol,
        )
        message = f"the {ea.chart_role} EA for {ea.symbol} did not answer in time"
        self._error(
            pending.consumer, pending.client_id, pending.next_part, ErrorKind.TIMEOUT, message
        )
        if self._settings.order_timing:
            self._order_ended(pending.hub_id, answered=False)

    def _order_ended(self, hub_id: int, *, answered: bool) -> None:
        """Logs a timed order's records, with its answer's receipt when it was answered, and
        forgets them."""
        timing = self._order_timings.pop(hub_id, None)
        if timing is not None:
            if answered:
                answered_us = self._frame_received_us
            else:
                answered_us = None
            logger.info(
                "order timing: hub_id=%d symbol=%s comment=%s H_RX=%d H_WRITE=%s H_ANSWER=%s",
                timing.hub_id,
                timing.symbol,
                timing.comment,
                timing.received_us,
                timing.written_us,
                answered_us,
            )

    def _transaction_received(
        self, ws, ea: _Ea, frame: binary.TradeTransaction, serving: bool
    ) -> None:
        """Logs which EA connection sent a trade transaction, for the burst test's search for
        verdicts reaching a consumer more than once."""
        logger.info(
            "transaction from: role=%s symbol=%s connection=%d serving=%s type=%d order=%d "
            "deal=%d result_order=%d request_id=%d request_symbol=%s",
            ea.chart_role,
            ea.symbol,
            ws.remote_address[1],
            serving,
            frame.transaction["type"],
            frame.transaction["order"],
            frame.transaction["deal"],
            frame.result["order"],
            frame.result["request_id"],
            frame.request["symbol"],
        )

    def _writing(self, ws, raw: bytes) -> None:
        """Stamps the start of an order's write to the execution EA."""
        _version, kind, _flags, hub_id, _count, _length = binary.HEADER.unpack_from(raw)
        timing = self._order_timings.get(hub_id)
        if (
            kind == binary.FrameKind.REQUEST
            and timing is not None
            and self._served.get(_EXECUTION) is ws
        ):
            timing.written_us = _monotonic_us()

    def _measured(
        self, pending: Pending, answer: binary.Answer, measured: calls.MeasuredFloors
    ) -> binary.Answer:
        """Takes a history EA's ranges answer as the symbol's floors, and answers the consumer the
        symbol's ranges from the store."""
        self._keep_floors(pending.symbol, measured)
        if not isinstance(pending.consumer, _PassRead) and self._first_ticks[pending.symbol] != 0:
            reason = self._resync.unsettled(
                pending.symbol,
                int(time.time()),
                pending.source,
                first_tick=self._first_ticks[pending.symbol],
            )
            if reason:
                error = binary.AnswerError(
                    ErrorKind.SYNCING, reason, int(self._settings.retry_after_s * 1000)
                )
                return binary.Answer(pending.client_id, 0, True, 0, error=error)
        ranges = self._ranges(pending.symbol, measured.maxbars)
        count, result = calls.write_result(pending.served, ranges)
        return binary.Answer(pending.client_id, 0, True, answer.last_error, count, result)

    def _keep_floors(self, symbol: str, measured: calls.MeasuredFloors) -> None:
        self._floors.replace(symbol, measured.floors, int(time.time()))
        self._first_ticks[symbol] = Conversion(self._clock, self._repeated_hours).utc(
            mirror.EpochUnit.SECONDS, measured.first_tick, symbol, "first_tick"
        )

    def _ranges(self, symbol: str, maxbars: int) -> calls.Ranges:
        """The symbol's ranges and certified UTC-day edge."""
        conversion = Conversion(self._clock, self._repeated_hours)
        floors = self._floors.of_symbol(symbol)
        series = {}
        for name in Series:
            if name in floors:
                floor = floors[name]
                advertised = conversion.utc(
                    mirror.EpochUnit.SECONDS, floor.value, f"{symbol} {name}", "floor"
                )
                series[name] = calls.SeriesRange(advertised, floor.measured_at, floor.generation)
        first_tick = self._first_ticks.get(symbol, 0)
        return calls.Ranges(
            maxbars,
            series,
            first_tick,
            self._resync.claimable_through(symbol, first_tick, int(time.time())),
            self._resync.failure(symbol),
        )

    def _deferred(self, ws, client_id: int, kind: ErrorKind, message: str) -> None:
        error = binary.AnswerError(kind, message, int(self._settings.retry_after_s * 1000))
        self._to_consumer(ws, binary.Answer(client_id, 0, True, 0, error=error))

    def _error(self, ws, client_id: int, part: int, kind: ErrorKind, message: str) -> None:
        error = binary.AnswerError(kind, message)
        self._to_consumer(ws, binary.Answer(client_id, part, True, 0, error=error))

    def _chart_failed(self, ws, client_id: int, key: ChartKey, wait: calls.Wait) -> None:
        """Refuses a request whose chart failed to open, carrying its MQL5 error."""
        chart_role, symbol = key
        mql5_error = self._failed[key]
        if chart_role in _TERMINAL_ROLES:
            message = f"the {chart_role} chart failed to open: MQL5 error {mql5_error}"
        else:
            message = f"the {chart_role} chart of {symbol} failed to open: MQL5 error {mql5_error}"
        if wait is calls.Wait.COMMAND:
            error = binary.AnswerError(ErrorKind.NOT_SERVED, message)
        else:
            error = binary.AnswerError(ErrorKind.EA_ERROR, message)
        self._to_consumer(ws, binary.Answer(client_id, 0, True, mql5_error, error=error))

    # ── Sending ───────────────────────────────────────────────────────────────

    def _outbound(self, ws) -> _Outbound:
        queue = asyncio.Queue()
        return _Outbound(queue, asyncio.create_task(self._send_queued(ws, queue)))

    def _to_consumer(self, ws, frame: binary.Frame) -> None:
        """Queues a frame for a consumer still connected."""
        if isinstance(ws, _PassRead) and isinstance(frame, binary.Answer):
            self._resync.answer(ws.symbol, frame, int(time.time()))
            return
        consumer = self._consumers.get(ws)
        if consumer is not None:
            self._enqueue(ws, consumer, binary.encode(frame))

    def _enqueue(self, ws, consumer: _Consumer, queued: bytes | _Part | _Notice) -> bool:
        """Queues a frame for a consumer; whether its queue had room. A consumer whose queue is full
        is closed with the overflow code."""
        if consumer.outbound.queue.qsize() < self._settings.consumer_queue_bound:
            consumer.outbound.queue.put_nowait(queued)
            return True
        else:
            logger.warning(
                "closing consumer %s: %d frames queued and not sent",
                ws.remote_address,
                self._settings.consumer_queue_bound,
            )
            self._drop(ws)
            self._close_later(ws, OVERFLOW, "queue overflow")
            return False

    def _to_ea(self, ws, frame: binary.Frame | _Control) -> None:
        """Queues a frame for an EA; an EA whose queue is full is closed with the overflow code."""
        ea = self._eas.get(ws)
        if ea is not None and ea.outbound.queue.qsize() < self._settings.ea_queue_bound:
            if isinstance(frame, _Control):
                ea.outbound.queue.put_nowait(frame)
            else:
                ea.outbound.queue.put_nowait(binary.encode(frame))
        elif ea is not None:
            logger.warning(
                "closing the %s EA for %s: %d frames queued and not sent",
                ea.chart_role,
                ea.symbol,
                self._settings.ea_queue_bound,
            )
            self._drop(ws)
            self._close_later(ws, OVERFLOW, "queue overflow")

    async def _send_queued(self, ws, queue: asyncio.Queue) -> None:
        """Sends a connection the frames queued for it, in the order they were queued, but a part or
        busy notice dropped while it waited, and a credit as what it is when its write starts; a
        part's completed write counts toward its confirmation."""
        try:
            while True:
                queued = await queue.get()
                if isinstance(queued, _Part):
                    if queued.pending.queued is queued:
                        queued.pending.queued = None
                    raw = None if queued.dropped else queued.raw
                elif isinstance(queued, _Notice):
                    if queued.pending.notice is queued:
                        queued.pending.notice = None
                    raw = None if queued.dropped else self._noticed(queued)
                elif isinstance(queued, _Control):
                    if queued.pending.control is queued:
                        queued.pending.control = None
                    raw = binary.encode(queued.frame)
                else:
                    raw = queued
                if raw is not None:
                    if self._settings.order_timing:
                        self._writing(ws, raw)
                    await ws.send(raw)
                    if isinstance(queued, _Part):
                        self._written(queued)
        except ConnectionClosed:
            # The connection's handler logs the close and drops it.
            pass

    def _noticed(self, notice: _Notice) -> bytes:
        left_s = math.ceil(notice.until - time.monotonic() - calls.BUSY_MARGIN_S)
        return binary.encode(binary.Busy(notice.pending.client_id, max(left_s, 0)))

    def _close_later(self, ws, code: int, reason: str) -> None:
        # Not awaited: the close waits on a peer that may not be reading.
        closing = asyncio.create_task(ws.close(code, reason))
        self._closing.add(closing)
        closing.add_done_callback(self._closing.discard)

    async def _keepalive(self, ws) -> None:
        """Pings the connection every interval, one ping outstanding, and fails it once a pong is
        overdue: past the ping timeout, or for an EA past its latest busy's bound or the end of its
        current hold when later. A hold's ending or replacement is read at once; a hold that ends
        on the EA's frame restarts the ping timeout from that frame."""
        while True:
            await asyncio.sleep(PING_INTERVAL_S)
            pinged = time.monotonic()
            try:
                pong = await ws.ping()
            except ConnectionClosed:
                return
            pong.add_done_callback(functools.partial(self._ponged, ws, pinged=pinged))
            heard = time.monotonic()
            while not pong.done():
                deadline = heard + PING_INTERVAL_S * PING_TIMEOUT_INTERVALS
                ea = self._eas.get(ws)
                hold = None
                if ea is not None:
                    hold = ea.hold
                waits = {pong}
                if hold is not None:
                    deadline = max(deadline, hold.until)
                    waits.add(hold.ended)
                busy_until = self._requests.busy_until(ws)
                if busy_until is not None:
                    deadline = max(deadline, busy_until)
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    await asyncio.wait(
                        waits, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
                    )
                    if hold is not None and hold.ended.done() and ea.hold is None:
                        heard = time.monotonic()
                else:
                    logger.warning("closing connection %s: its pong is overdue", ws.remote_address)
                    self._drop(ws)
                    self._close_later(ws, CloseCode.INTERNAL_ERROR, "keepalive ping timeout")
                    return

    async def _refuse(self, ws, message: str) -> None:
        """Answers a frame the hub cannot handle with a refusal, then closes the connection."""
        self._drop(ws)
        try:
            await ws.send(binary.encode(binary.Refusal(message)))
        except ConnectionClosed as closed:
            logger.info("connection %s closed before its refusal: %s", ws.remote_address, closed)
        await ws.close(CloseCode.PROTOCOL_ERROR)

    def _drop(self, ws) -> None:
        """Forgets a connection. A consumer's subscriptions leave the wanted frames with it, its
        reads are cancelled, and its commands still produced are answered to no one; an EA that
        served its role and symbol leaves them unserved, each request it still produced answered
        ea_gone, a re-sync's history close still pending, a chart still in use requested again,
        and one out of use closed; a last part it sent is still delivered."""
        self._finish_resync_closes()
        consumer = self._consumers.pop(ws, None)
        ea = self._eas.pop(ws, None)
        if consumer is not None:
            consumer.outbound.sender.cancel()
            for pending in self._requests.of_consumer(ws):
                if pending.served.wait is not calls.Wait.COMMAND:
                    self._cancel(pending)
                elif pending.produced:
                    self._requests.remove(pending)
            self._requests.consumer_left(ws)
            for subscription in consumer.subscriptions:
                self._forget_subscriber(ws, subscription)
            self._mark_used(consumer.subscriptions)
            for symbol in {
                item.symbol for item in consumer.subscriptions if item.symbol is not None
            }:
                self._tell_publisher(symbol)
        elif ea is not None:
            ea.outbound.sender.cancel()
            for hub_id in [
                hub_id for hub_id, cancelled in self._cancelled.items() if cancelled.ea is ws
            ]:
                cancelled = self._cancelled.pop(hub_id)
                if cancelled.first_download:
                    self._resync.end_first_download(cancelled.symbol)
            if self._served.get(ea.key) is ws:
                logger.info(
                    "%s EA for %s disconnected: %s", ea.chart_role, ea.symbol, ws.remote_address
                )
                del self._served[ea.key]
                if ea.key in self._close_sent:
                    logger.info("chart close answered: %s %s", ea.chart_role, ea.symbol)
                if ea.chart_role is ChartRole.HISTORY and ea.key in self._close_sent:
                    self._closed_at[ea.key] = time.monotonic()
                message = f"the {ea.chart_role} EA for {ea.symbol} left"
                if ea.chart_role is ChartRole.HISTORY and ea.key not in self._close_sent:
                    self._resync.ea_gone(ea.symbol, int(time.time()))
                for pending in self._requests.of_ea(ws):
                    if pending.first_download:
                        self._resync.end_first_download(pending.symbol)
                    self._requests.remove(pending)
                    if not isinstance(pending.consumer, _PassRead):
                        self._error(
                            pending.consumer,
                            pending.client_id,
                            pending.next_part,
                            ErrorKind.EA_GONE,
                            message,
                        )
                    if self._settings.order_timing:
                        self._order_ended(pending.hub_id, answered=False)
                if ea.chart_role is ChartRole.SPAWNER:
                    self._spawner = None
                    self._chart_status = None
                    for key in list(self._close_sent):
                        if key not in self._resync_closing:
                            del self._close_sent[key]
                elif ea.chart_role in (ChartRole.ACCOUNT, ChartRole.EXECUTION):
                    self._request_chart(ea.key)
                else:
                    if ea.chart_role is ChartRole.PUBLISHER:
                        del self._told[ea.symbol]
                    now = time.monotonic()
                    if ea.key in self._resync_closing:
                        pass
                    elif self._in_use(ea.key, now, include_resync=ea.key not in self._close_sent):
                        self.use_chart(ea.key)
                    elif self._spawner is not None and ea.key not in self._close_sent:
                        logger.info(
                            "%s EA for %s left its chart out of use: closing it",
                            ea.chart_role,
                            ea.symbol,
                        )
                        self._close_chart(ea.key, now)


def _monotonic_us() -> int:
    return round(time.monotonic() * 1_000_000)


def serve_hub(hub: Hub, host: str, port: int):
    """The hub served on `host`:`port` with /health; the hub keeps every connection alive itself,
    and drops one within the close timeout."""
    return serve(
        hub.handler,
        host,
        port,
        process_request=hub.process_request,
        ping_interval=None,
        close_timeout=CLOSE_TIMEOUT_S,
    )


async def _serve(settings: HubSettings) -> None:
    clock = BrokerClock(settings.broker_tz, timedelta(hours=settings.broker_offset_hours))
    hub = Hub(clock, settings)
    hub.start()
    try:
        async with serve_hub(hub, "0.0.0.0", settings.hub_port):
            while True:
                await asyncio.sleep(_IDLE_SWEEP_S)
                # Let an expired download hand its chart to the due pass before idle cleanup.
                await hub._resync.sweep(int(time.time()))
                hub.close_idle_charts()
    finally:
        await hub._resync.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = read_hub_settings(os.environ)
    logger.info(
        "hub on port %d, broker clock %s %+d h, charts closed after %d s out of use",
        settings.hub_port,
        settings.broker_tz.key,
        settings.broker_offset_hours,
        settings.chart_idle_seconds,
    )
    asyncio.run(_serve(settings))


def _json(connection, status: HTTPStatus, body: dict[str, object]) -> Response:
    response = connection.respond(status, json.dumps(body))
    del response.headers["Content-Type"]
    response.headers["Content-Type"] = "application/json"
    return response


if __name__ == "__main__":
    main()
