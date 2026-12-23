"""The client's hub session on NT's WebSocketClient against a hub double: its streams, its calls
under their correlation ids, their typed errors, its deadlines, and what a reconnect resends."""

import asyncio
import gc
import inspect
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock
from zoneinfo import ZoneInfo

import numpy as np
import pytest
import websockets
from hub_double import HubDouble, asked, assert_frame_equal, eventually, tick_rows, zeroed
from send_double import FailingSend, send_error
from websockets.asyncio.server import serve

from mt5connector.client import errors
from mt5connector.client import hub as hub_module
from mt5connector.client.config import MT5Config
from mt5connector.client.errors import (
    EaError,
    EaGone,
    HubTimeout,
    InvalidWindow,
    NoPublisher,
    NotReady,
    Overflow,
    ProtocolError,
    ResponseLost,
    ServerUnreachable,
    Syncing,
)
from mt5connector.client.hub import HubSession
from mt5connector.server.settings import read_hub_settings
from mt5connector.server.wire.broker_clock import BrokerClock
from mt5connector.server.ws_server import Hub, serve_hub
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.binary import ErrorKind, Sender
from mt5connector.wire.history_wire import BARS, Series
from mt5connector.wire.push_wire import (
    CommandKind,
    CommandSide,
    Stream,
    Subscription,
    TransactionType,
)

Call = calls.Call
HELLO = binary.AdapterHello()
_TICKS = np.dtype(list(mirror.TICKS.dtype))
SAFETY_TIMEOUT_S = 60


def tick(msc=0):
    return {
        "time": 1_752_570_000,
        "bid": 1.085,
        "ask": 1.08512,
        "last": 0.0,
        "volume": 0,
        "time_msc": 1_752_570_000_000 + msc,
        "flags": 6,
        "volume_real": 0.0,
    }


def account(login):
    return zeroed(calls.CALLS[Call.ACCOUNT_INFO].layout, login=login)


def config(port):
    return MT5Config(
        account=12345678,
        server="Broker-Demo",
        ws_url=f"ws://127.0.0.1:{port}",
        reconnect_initial_delay_s=0.05,
        reconnect_max_delay_s=0.2,
    )


class Owner:
    """What a session's owner sees: the frames handed to it and its reconnects."""

    def __init__(self, fails=False):
        self.frames = []
        self.reconnects = 0
        self.fails = fails
        self.log = MagicMock()

    def on_frame(self, frame):
        if self.fails:
            raise ValueError("the owner cannot handle it")
        self.frames.append(frame)

    def on_reconnect(self):
        self.reconnects += 1


def session(hub, owner):
    return HubSession(
        config(hub.port), asyncio.get_running_loop(), owner.on_frame, owner.on_reconnect, owner.log
    )


# ── Streams ───────────────────────────────────────────────────────────────────


async def test_connect_says_hello_and_subscribes_what_is_wanted_under_op_ids(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.subscribe(Subscription(Stream.TICKS, "EURUSD"))

    await hub_session.connect()
    await hub_session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    await eventually(lambda: hub.received and len(hub.received[0]) == 3)

    assert hub.received == [
        [
            HELLO,
            binary.Subscribe(1, Subscription(Stream.TICKS, "EURUSD")),
            binary.Subscribe(2, Subscription(Stream.TRADE_TRANSACTIONS)),
        ]
    ]
    await asyncio.sleep(0.1)
    assert owner.frames == []
    await hub_session.disconnect()


@pytest.mark.parametrize(
    "frame",
    [
        binary.Ticks("EURUSD", tick_rows(tick(1), tick(2))),
        binary.Bar(
            "EURUSD",
            Series.M1,
            {
                "time": 60,
                "open": 1.0,
                "high": 1.1,
                "low": 0.9,
                "close": 1.05,
                "tick_volume": 3,
                "spread": 1,
                "real_volume": 0,
                "time_close": 120,
            },
        ),
        binary.TradeTransaction(
            zeroed(binary.TRADE_TRANSACTION, type=TransactionType.DEAL_ADD),
            zeroed(binary.TRADE_REQUEST),
            zeroed(binary.TRADE_RESULT),
            zeroed(binary.BRACKET_RECORD),
        ),
    ],
    ids=["ticks", "bar", "transaction"],
)
async def test_a_pushed_stream_frame_is_handed_to_the_owner(hub, frame):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await eventually(lambda: hub.connections)

    await hub.push(frame)

    await eventually(lambda: owner.frames)
    assert len(owner.frames) == 1
    assert_frame_equal(owner.frames[0], frame)
    await hub_session.disconnect()


async def test_an_unsubscribe_is_sent_and_leaves_the_wanted_set(hub):
    hub_session = session(hub, Owner())
    ticks = Subscription(Stream.TICKS, "EURUSD")
    await hub_session.connect()
    await hub_session.subscribe(ticks)

    await hub_session.unsubscribe(ticks)
    await eventually(lambda: len(hub.received[0]) == 3)

    assert hub.received[0][2] == binary.Unsubscribe(2, ticks)
    await hub_session.disconnect()


async def test_a_reconnect_resends_the_hello_and_the_whole_wanted_set_after_telling_the_owner(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.subscribe(Subscription(Stream.TICKS, "EURUSD"))
    await hub_session.subscribe(Subscription(Stream.BARS, "XAUUSD", Series.H1))
    await hub_session.subscribe(Subscription(Stream.TICKS, "GBPUSD"))
    await hub_session.unsubscribe(Subscription(Stream.TICKS, "GBPUSD"))
    await hub_session.connect()
    await eventually(lambda: hub.received and len(hub.received[0]) == 3)

    await hub.connections[0].close(4008, "queue overflow")
    await eventually(lambda: len(hub.received) == 2 and len(hub.received[1]) == 3)

    assert owner.reconnects == 1
    assert hub.received[1] == [
        HELLO,
        binary.Subscribe(3, Subscription(Stream.TICKS, "EURUSD")),
        binary.Subscribe(4, Subscription(Stream.BARS, "XAUUSD", Series.H1)),
    ]
    await hub_session.disconnect()


class HeldSocket:
    """NT's WebSocketClient once connected, recording each frame as it is sent and holding the send
    of the first frame `hold` matches until released."""

    def __init__(self, hold):
        self.sent = []
        self.hold = hold
        self.holding = asyncio.Event()
        self.released = asyncio.Event()
        self.epoch = 0

    def is_active(self):
        return True

    def is_reconnecting(self):
        return False

    def connection_epoch(self):
        return self.epoch

    async def send_on_connection(self, data, connection_epoch):
        if connection_epoch != self.epoch:
            raise send_error("connection changed")
        if not self.sent:
            frame = binary.decode_hello(data)
        else:
            frame = binary.decode(data, Sender.ADAPTER)
        self.sent.append(frame)
        if self.hold(frame) and not self.holding.is_set():
            self.holding.set()
            await self.released.wait()


class EpochSocket:
    """A writer which can replace its connection while one completion remains held."""

    def __init__(self, hold=None, failure="write failed"):
        self.epoch = 0
        self.active = True
        self.reconnecting = False
        self.hold = hold
        self.failure = failure
        self.holding = asyncio.Event()
        self.released = asyncio.Event()
        self.attempted = []
        self.received = []

    def connection_epoch(self):
        return self.epoch

    def is_active(self):
        return self.active

    def is_reconnecting(self):
        return self.reconnecting

    async def send_on_connection(self, raw, connection_epoch):
        if raw[1] == binary.FrameKind.HELLO:
            frame = binary.decode_hello(raw)
        else:
            frame = binary.decode(raw, Sender.ADAPTER)
        self.attempted.append((connection_epoch, frame))
        if not self.active or self.reconnecting:
            raise send_error("not active")
        if connection_epoch != self.epoch:
            raise send_error("connection changed")
        if type(frame) is self.hold and not self.holding.is_set():
            self.holding.set()
            await self.released.wait()
            raise send_error(self.failure)
        self.received.append((connection_epoch, frame))


@pytest.mark.parametrize("hold", [binary.AdapterHello, binary.Subscribe])
@pytest.mark.parametrize(
    "failure",
    [
        "not active",
        "connection changed",
        "enqueue failed",
        "write failed",
        "write timed out",
        "completion lost",
    ],
)
async def test_an_overtaken_resend_ends_on_failure_and_the_new_epoch_sends_the_whole_set(
    hold, failure
):
    owner = Owner()
    hub_session = HubSession(
        config(1), asyncio.get_running_loop(), owner.on_frame, owner.on_reconnect, owner.log
    )
    wanted = [Subscription(Stream.TICKS, symbol) for symbol in ("EURUSD", "GBPUSD")]
    for subscription in wanted:
        await hub_session.subscribe(subscription)
    socket = EpochSocket(hold, failure)
    hub_session._ws = socket
    hub_session._on_reconnected_off_loop()
    await asyncio.wait_for(socket.holding.wait(), 1)

    socket.epoch = 1
    hub_session._on_reconnected_off_loop()
    socket.released.set()
    await eventually(lambda: len([epoch for epoch, _ in socket.received if epoch == 1]) == 3)
    await asyncio.gather(*hub_session._tasks)

    old = [frame for epoch, frame in socket.attempted if epoch == 0]
    assert [type(frame) for frame in old] == (
        [binary.AdapterHello]
        if hold is binary.AdapterHello
        else [binary.AdapterHello, binary.Subscribe]
    )
    current = [frame for epoch, frame in socket.received if epoch == 1]
    assert current[0] == HELLO
    assert [frame.subscription for frame in current[1:]] == wanted
    assert owner.reconnects == 2


async def test_a_delayed_native_callback_keeps_its_epoch_and_sends_nothing_when_obsolete():
    owner = Owner()
    hub_session = HubSession(
        config(1), asyncio.get_running_loop(), owner.on_frame, owner.on_reconnect, owner.log
    )
    wanted = Subscription(Stream.TICKS, "EURUSD")
    await hub_session.subscribe(wanted)
    socket = EpochSocket()
    hub_session._ws = socket

    socket.epoch = 1
    hub_session._on_reconnected_off_loop()
    socket.epoch = 2
    hub_session._on_reconnected_off_loop()
    await eventually(lambda: len(socket.received) == 2)
    await asyncio.gather(*hub_session._tasks)

    assert socket.attempted == [(2, HELLO), (2, binary.Subscribe(1, wanted))]
    assert owner.reconnects == 1


@pytest.mark.parametrize("subscribe", [True, False], ids=["subscribe", "unsubscribe"])
async def test_a_refused_subscription_change_is_left_to_the_next_epochs_wanted_set(subscribe):
    owner = Owner()
    hub_session = HubSession(config(1), asyncio.get_running_loop(), owner.on_frame, None, owner.log)
    wanted = Subscription(Stream.TICKS, "EURUSD")
    if not subscribe:
        await hub_session.subscribe(wanted)
    socket = EpochSocket()
    hub_session._ws = socket
    hub_session._on_reconnected_off_loop()
    await eventually(lambda: len(socket.received) == (1 if subscribe else 2))
    socket.hold = binary.Subscribe if subscribe else binary.Unsubscribe
    socket.failure = "connection changed"
    socket.released.set()

    if subscribe:
        await hub_session.subscribe(wanted)
    else:
        await hub_session.unsubscribe(wanted)
    socket.epoch = 1
    hub_session._on_reconnected_off_loop()
    await eventually(lambda: any(epoch == 1 for epoch, _ in socket.received))
    await asyncio.gather(*hub_session._tasks)

    current = [frame for epoch, frame in socket.received if epoch == 1]
    assert current[0] == HELLO
    assert [frame.subscription for frame in current[1:]] == ([wanted] if subscribe else [])


async def test_requests_during_reconnect_fail_before_the_connection_watch_notices():
    owner = Owner()
    hub_session = HubSession(config(1), asyncio.get_running_loop(), owner.on_frame, None, owner.log)
    socket = EpochSocket()
    hub_session._ws = socket
    hub_session._on_reconnected_off_loop()
    await eventually(lambda: socket.received == [(0, HELLO)])
    socket.reconnecting = True
    before = list(socket.attempted)

    for call, arguments in (
        (Call.ACCOUNT_INFO, {}),
        (Call.SUBMIT, submit_intent()),
    ):
        with pytest.raises(errors.NotSent, match="reconnecting"):
            await asyncio.wait_for(hub_session.request(call, **arguments), SAFETY_TIMEOUT_S)
    assert socket.attempted == before


@pytest.mark.parametrize("active", [False, True], ids=["closed", "active-reconnecting"])
async def test_a_dropped_socket_fails_every_read_without_waiting_for_a_reconnect(
    monkeypatch, active
):
    class DroppedSocket(HeldSocket):
        def __init__(self):
            super().__init__(lambda frame: False)
            self.active = True
            self.reconnecting = False

        def is_active(self):
            return self.active

        def is_reconnecting(self):
            return self.reconnecting

        async def disconnect(self):
            self.active = False

    socket = DroppedSocket()
    client = MagicMock()
    client.connect = AsyncMock(return_value=socket)
    monkeypatch.setattr(hub_module, "WebSocketClient", client)
    monkeypatch.setattr(hub_module, "PING_INTERVAL_S", 1)
    owner = Owner()
    clock = ControlledLoop(asyncio.get_running_loop())
    hub_session = HubSession(config(1), clock, owner.on_frame, None, owner.log)
    await hub_session.connect()
    reads = [
        asyncio.create_task(hub_session.ranges(symbol=symbol)) for symbol in ("EURUSD", "GBPUSD")
    ]
    try:
        await eventually(
            lambda: len([frame for frame in socket.sent if isinstance(frame, binary.Request)]) == 2
        )
        timers = list(clock.timers)
        socket.active = active
        socket.reconnecting = active
        for read in reads:
            with pytest.raises(ResponseLost, match="connection dropped"):
                await asyncio.wait_for(asyncio.shield(read), SAFETY_TIMEOUT_S)
        assert all(timer.cancelled() for timer in timers)
        assert owner.reconnects == 0
        sent = list(socket.sent)
        for call, arguments in (
            (Call.ACCOUNT_INFO, {}),
            (Call.SUBMIT, submit_intent()),
        ):
            with pytest.raises(errors.NotSent):
                await asyncio.wait_for(hub_session.request(call, **arguments), SAFETY_TIMEOUT_S)
        assert socket.sent == sent
    finally:
        for read in reads:
            if not read.done():
                read.cancel()
        await asyncio.gather(*reads, return_exceptions=True)
        await hub_session.disconnect()


def held_by_the_hub(frames) -> set:
    """The streams a hub holds after the frames, in order."""
    held = set()
    for frame in frames:
        if isinstance(frame, binary.Subscribe):
            held.add(frame.subscription)
        elif isinstance(frame, binary.Unsubscribe):
            held.discard(frame.subscription)
    return held


async def test_an_unsubscribe_while_the_reconnect_resends_is_not_undone_by_it():
    owner = Owner()
    hub_session = HubSession(config(1), asyncio.get_running_loop(), owner.on_frame, None, owner.log)
    eurusd = Subscription(Stream.TICKS, "EURUSD")
    gbpusd = Subscription(Stream.TICKS, "GBPUSD")
    await hub_session.subscribe(eurusd)
    await hub_session.subscribe(gbpusd)
    socket = HeldSocket(lambda frame: getattr(frame, "subscription", None) == eurusd)
    hub_session._ws = socket

    hub_session._on_reconnected(socket.connection_epoch())
    await socket.holding.wait()
    unsubscribe = asyncio.ensure_future(hub_session.unsubscribe(gbpusd))
    await asyncio.wait({unsubscribe}, timeout=0.05)
    socket.released.set()
    await asyncio.gather(unsubscribe, *hub_session._tasks)

    assert held_by_the_hub(socket.sent) == {eurusd}


async def test_after_a_reconnect_a_subscribe_waits_for_the_hello_and_rides_the_resend():
    owner = Owner()
    hub_session = HubSession(config(1), asyncio.get_running_loop(), owner.on_frame, None, owner.log)
    await hub_session.subscribe(Subscription(Stream.TICKS, "EURUSD"))
    socket = HeldSocket(lambda frame: False)
    hub_session._ws = socket

    hub_session._on_reconnected(socket.connection_epoch())
    await hub_session.subscribe(Subscription(Stream.TICKS, "GBPUSD"))
    await hub_session.unsubscribe(Subscription(Stream.TICKS, "EURUSD"))
    await asyncio.gather(*hub_session._tasks)

    assert socket.sent == [HELLO, binary.Subscribe(1, Subscription(Stream.TICKS, "GBPUSD"))]
    await hub_session.subscribe(Subscription(Stream.TICKS, "USDJPY"))
    assert socket.sent[-1] == binary.Subscribe(2, Subscription(Stream.TICKS, "USDJPY"))


async def test_a_request_before_its_first_hello_is_not_sent():
    owner = Owner()
    clock = ControlledLoop(asyncio.get_running_loop())
    hub_session = HubSession(config(1), clock, owner.on_frame, None, owner.log)
    socket = HeldSocket(lambda frame: isinstance(frame, binary.AdapterHello))
    hub_session._ws = socket
    resend = asyncio.create_task(hub_session._send_wanted(socket.connection_epoch()))
    await socket.holding.wait()
    try:
        with pytest.raises(
            ServerUnreachable, match="account_info: not sent:.*awaiting its hello"
        ) as caught:
            await asyncio.wait_for(hub_session.account_info(), SAFETY_TIMEOUT_S)
        assert type(caught.value) is errors.NotSent
        assert socket.sent == [HELLO]
        assert clock.timers == []
    finally:
        socket.released.set()
        await resend


async def test_a_request_during_sixty_subscription_replay_is_sent_after_the_hello():
    owner = Owner()
    hub_session = HubSession(config(1), asyncio.get_running_loop(), owner.on_frame, None, owner.log)
    wanted = [Subscription(Stream.TICKS, f"S{index:02}") for index in range(60)]
    for subscription in wanted:
        await hub_session.subscribe(subscription)
    socket = HeldSocket(lambda frame: isinstance(frame, binary.Subscribe))
    hub_session._ws = socket
    hub_session._on_reconnected(socket.connection_epoch())
    await socket.holding.wait()
    read = asyncio.create_task(hub_session.account_info())
    try:
        await asyncio.wait_for(
            eventually(lambda: any(isinstance(frame, binary.Request) for frame in socket.sent)),
            SAFETY_TIMEOUT_S,
        )
        request = next(frame for frame in socket.sent if isinstance(frame, binary.Request))
        assert len([frame for frame in socket.sent if isinstance(frame, binary.Subscribe)]) == 1
        count, body = calls.write_result(calls.CALLS[Call.ACCOUNT_INFO], account(42))
        hub_session._on_message(
            binary.encode(binary.Answer(request.request_id, 0, True, 0, count, body))
        )
        assert (await asyncio.wait_for(read, SAFETY_TIMEOUT_S)).result.login == 42
    finally:
        socket.released.set()
        if not read.done():
            read.cancel()
        await asyncio.gather(read, return_exceptions=True)
        await asyncio.gather(*hub_session._tasks)
    assert socket.sent[0] == HELLO
    assert [
        frame.subscription for frame in socket.sent if isinstance(frame, binary.Subscribe)
    ] == wanted


@pytest.mark.parametrize(
    ("reconnect", "expected", "message"),
    [
        (False, errors.NotSent, "account_info: not sent:.*write"),
        (True, ResponseLost, "account_info:.*connection was lost"),
    ],
)
async def test_a_refused_write_preserves_the_first_flight_outcome(
    hub, reconnect, expected, message
):
    owner = Owner()
    clock = ControlledLoop(asyncio.get_running_loop())
    hub_session = HubSession(config(hub.port), clock, owner.on_frame, owner.on_reconnect, owner.log)
    await hub_session.connect()
    connected_socket = hub_session._ws

    class RefusingSocket(HeldSocket):
        async def send_on_connection(self, raw, connection_epoch):
            if raw[1] == binary.FrameKind.HELLO:
                return
            if reconnect:
                self.epoch += 1
                hub_session._on_reconnected(self.epoch)
            error = send_error("not active")
            error.args = ("write refused",)
            raise error

    socket = RefusingSocket(lambda frame: False)
    hub_session._ws = socket
    try:
        with pytest.raises(ServerUnreachable, match=message) as caught:
            await asyncio.wait_for(hub_session.account_info(), SAFETY_TIMEOUT_S)
        assert type(caught.value) is expected
        assert socket.sent == []
        assert clock.timers and all(timer.cancelled() for timer in clock.timers)
    finally:
        hub_session._ws = connected_socket
        await hub_session.disconnect()


async def test_a_command_refused_not_served_raises_the_hubs_reason_without_reasking(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()
    hub.answers[Call.SUBMIT] = [
        binary.AnswerError(ErrorKind.NOT_SERVED, "no publisher for X; chart requested")
    ]
    try:
        with pytest.raises(errors.HubAnswerError, match="submit: no publisher for X") as caught:
            await asyncio.wait_for(hub_session.submit(**submit_intent("X")), SAFETY_TIMEOUT_S)
        assert type(caught.value) is errors.NotServed
        assert len(hub.asked(Call.SUBMIT)) == 1
    finally:
        await hub_session.disconnect()


async def test_a_refusal_and_an_undecodable_frame_are_logged_and_the_stream_goes_on(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await eventually(lambda: hub.connections)
    frame = binary.Ticks("EURUSD", tick_rows(tick()))

    await hub.push(binary.Refusal("a text frame"))
    await hub.connections[-1].send('{"v": 1, "type": "tick"}')
    await hub.push(frame)

    await eventually(lambda: owner.frames)
    assert len(owner.frames) == 1
    assert_frame_equal(owner.frames[0], frame)
    errors = [call.args[0] for call in owner.log.error.call_args_list]
    assert errors[0] == "hub session: the hub refused a frame: a text frame"
    assert errors[1].startswith("hub session: a frame it cannot decode: offset 0: version 123")
    await hub_session.disconnect()


async def test_a_frame_the_owner_fails_on_is_logged_and_the_session_goes_on(hub):
    owner = Owner(fails=True)
    hub_session = session(hub, owner)
    await hub_session.connect()
    await eventually(lambda: hub.connections)

    await hub.push(binary.Ticks("EURUSD", tick_rows(tick())))
    await hub.push(binary.Ticks("EURUSD", tick_rows(tick())))

    await eventually(lambda: len(owner.log.exception.call_args_list) == 2)
    message, failure = owner.log.exception.call_args.args
    assert message == "hub session: a Ticks frame failed"
    assert isinstance(failure, ValueError)
    await hub_session.disconnect()


async def test_a_second_connect_and_a_disconnect_never_connected_raise(hub):
    hub_session = session(hub, Owner())
    with pytest.raises(RuntimeError):
        await hub_session.disconnect()
    await hub_session.connect()
    with pytest.raises(RuntimeError):
        await hub_session.connect()
    await hub_session.disconnect()


# ── Calls ─────────────────────────────────────────────────────────────────────


def test_each_call_is_a_method_with_its_registry_signature():
    signature = inspect.signature(HubSession.copy_rates_range)
    optional = inspect.signature(HubSession.history_deals_get)

    assert list(signature.parameters) == ["self", "symbol", "timeframe", "date_from", "date_to"]
    assert all(
        parameter.default is inspect.Parameter.empty for parameter in signature.parameters.values()
    )
    assert [parameter.default for parameter in optional.parameters.values()][1:] == [None] * 5


async def test_a_call_resolves_with_its_typed_result_and_the_error_its_answer_folds_in(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    ticked = asyncio.create_task(hub_session.symbol_info_tick("EURUSD"))
    (request,) = await asked(hub)
    await hub.answer(request, tick(), last_error=4301)
    answered = await asyncio.wait_for(ticked, 1)

    assert calls.decode_arguments(calls.CALLS[Call.SYMBOL_INFO_TICK], request) == {
        "symbol": "EURUSD"
    }
    assert (answered.result, answered.last_error) == (calls.Tick(**tick()), 4301)
    await hub_session.disconnect()


async def test_two_calls_answered_in_reverse_order_resolve_each_with_its_own_answer(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    account_read = asyncio.create_task(hub_session.account_info())
    tick_read = asyncio.create_task(hub_session.symbol_info_tick("EURUSD"))
    requests = {request.call: request for request in await asked(hub, 2)}
    first, second = requests[Call.ACCOUNT_INFO], requests[Call.SYMBOL_INFO_TICK]
    await hub.answer(second, tick())
    await hub.answer(first, account(1_234))

    assert (await asyncio.wait_for(account_read, 1)).result.login == 1_234
    assert (await asyncio.wait_for(tick_read, 1)).result == calls.Tick(**tick())
    assert first.request_id != second.request_id
    await hub_session.disconnect()


async def test_an_answer_in_parts_is_assembled(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(
        hub_session.copy_ticks_range("EURUSD", 1_752_570_000, 1_752_570_060, 1)
    )
    (request,) = await asked(hub)
    first = np.array([tuple(tick(1).values())], dtype=_TICKS)
    rest = np.array([tuple(tick(2).values()), tuple(tick(3).values())], dtype=_TICKS)
    await hub.answer(request, first, last=False)
    await hub.answer(request, rest, part=1)
    answered = await asyncio.wait_for(read, 1)

    assert answered.result["time_msc"].tolist() == [
        1_752_570_000_001,
        1_752_570_000_002,
        1_752_570_000_003,
    ]
    await hub_session.disconnect()


@pytest.mark.parametrize(
    ("error", "raised", "retry_after_s"),
    [
        (binary.AnswerError(ErrorKind.SYNCING, "unproven", 5_000), Syncing, 5.0),
        (binary.AnswerError(ErrorKind.NOT_READY, "clock", 250), NotReady, 0.25),
        (binary.AnswerError(ErrorKind.NO_PUBLISHER, "chart", 1_000), NoPublisher, 1.0),
        (binary.AnswerError(ErrorKind.INVALID_WINDOW, "future"), InvalidWindow, None),
        (binary.AnswerError(ErrorKind.OVERFLOW, "full"), Overflow, None),
        (binary.AnswerError(ErrorKind.EA_GONE, "left"), EaGone, None),
        (binary.AnswerError(ErrorKind.TIMEOUT, "late"), HubTimeout, None),
        (binary.AnswerError(ErrorKind.EA_ERROR, ""), EaError, None),
    ],
    ids=lambda value: value.__name__ if isinstance(value, type) else "",
)
async def test_each_error_kind_raises_its_own_error(hub, error, raised, retry_after_s):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(hub_session.symbol_info("EURUSD"))
    (request,) = await asked(hub)
    await hub.fail(request, error, last_error=4301)

    with pytest.raises(raised, match=f"^symbol_info: {error.message}$") as failed:
        await asyncio.wait_for(read, 1)
    assert failed.value.last_error == 4301
    assert getattr(failed.value, "retry_after_s", None) == retry_after_s
    await hub_session.disconnect()


async def test_deferring_asks_again_after_each_deferring_answer_until_it_is_answered(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(hub_session.deferring(Call.ACCOUNT_INFO))
    for count, kind in enumerate(
        (ErrorKind.NOT_READY, ErrorKind.NO_PUBLISHER, ErrorKind.SYNCING), start=1
    ):
        requests = await asked(hub, count)
        await hub.fail(requests[-1], binary.AnswerError(kind, "", 20))
    requests = await asked(hub, 4)
    await hub.answer(requests[-1], account(7))

    assert (await asyncio.wait_for(read, 1)).result.login == 7
    await hub_session.disconnect()


async def test_deferring_raises_an_answer_that_does_not_defer(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(hub_session.deferring(Call.ACCOUNT_INFO))
    (request,) = await asked(hub)
    await hub.fail(request, binary.AnswerError(ErrorKind.EA_GONE, "left"))

    with pytest.raises(EaGone):
        await asyncio.wait_for(read, 1)
    await hub_session.disconnect()


async def test_deferring_stops_when_its_caller_cancels(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(hub_session.deferring(Call.ACCOUNT_INFO))
    (request,) = await asked(hub)
    await hub.fail(request, binary.AnswerError(ErrorKind.NOT_READY, "", 60_000))
    await asyncio.sleep(0.05)
    read.cancel()

    with pytest.raises(asyncio.CancelledError):
        await read
    assert len(hub.requests()) == 1
    await hub_session.disconnect()


def recorded(loop) -> list:
    """Every context the loop's exception handler is called with from now on."""
    reported = []
    loop.set_exception_handler(lambda loop, context: reported.append(context))
    return reported


async def collected(loop) -> None:
    """Lets the loop run a few turns and collects garbage, so an exception nothing retrieved is
    reported, then restores the loop's handler."""
    for _ in range(5):
        await asyncio.sleep(0)
    gc.collect()
    loop.set_exception_handler(None)


async def test_a_call_cancelled_while_its_request_is_sent_leaves_nothing_to_fail(hub, monkeypatch):
    hub_session = session(hub, Owner())
    await hub_session.connect()
    loop = asyncio.get_running_loop()
    reported = recorded(loop)
    sending = asyncio.Event()
    never = asyncio.Event()

    async def held(raw, epoch):
        sending.set()
        await never.wait()

    monkeypatch.setattr(hub_session, "_send", held)
    read = asyncio.create_task(hub_session.account_info())
    await sending.wait()
    read.cancel()
    with pytest.raises(asyncio.CancelledError):
        await read

    assert hub_session._in_flight == {}
    await hub_session.disconnect()
    await collected(loop)
    assert reported == []


@pytest.mark.parametrize("winner", ["reconnect", "disconnect", "expiry"])
@pytest.mark.parametrize("kind", ["write failed", "write timed out", "completion lost"])
async def test_an_ended_flight_ignores_a_late_send_failure(hub, monkeypatch, winner, kind):
    owner = Owner()
    clock = ControlledLoop(asyncio.get_running_loop())
    hub_session = HubSession(config(hub.port), clock, owner.on_frame, owner.on_reconnect, owner.log)
    await hub_session.connect()
    loop = asyncio.get_running_loop()
    reported = recorded(loop)
    received = asyncio.Event()
    release = asyncio.Event()
    socket = FailingSend(
        hub_session._ws, Call.ACCOUNT_INFO, kind, received=received, release=release
    )
    hub_session._ws = socket
    deadline = 0.05
    if winner == "expiry":
        monkeypatch.setattr(hub_module, "_DEADLINES", {calls.Wait.READ: deadline})
        monkeypatch.setattr(hub_module, "SESSION_MARGIN_S", 0)
    reading = asyncio.create_task(hub_session.account_info())
    try:
        await asked(hub)
        received.set()
        if winner == "reconnect":
            await hub.connections[0].close()
            await eventually(lambda: owner.reconnects == 1)
            message = "hub session: account_info: unanswered: the hub connection was lost"
        elif winner == "disconnect":
            await hub_session.disconnect()
            message = "hub session: account_info: unanswered: the session disconnected"
        else:
            await clock.advance(deadline)
            message = "hub session: account_info unanswered past the session's deadline"
        release.set()
        with pytest.raises(ResponseLost) as failed:
            await asyncio.wait_for(reading, 1)
        assert type(failed.value) is ResponseLost
        assert str(failed.value) == message
        assert "delivery unknown" not in str(failed.value)
        assert socket.finished.is_set()
        assert len(hub.asked(Call.ACCOUNT_INFO)) == 1
    finally:
        release.set()
        await asyncio.gather(reading, return_exceptions=True)
        if hub_session.connected:
            await hub_session.disconnect()
        await collected(loop)
    assert reported == []


async def cancelled_once_sent(hub, hub_session, monkeypatch, call) -> binary.Request:
    """Runs a call, cancels it once its request was sent, and gives the request the hub received."""
    sent_once = asyncio.Event()
    send = hub_session._send

    async def sending(raw, epoch):
        sent = await send(raw, epoch)
        sent_once.set()
        return sent

    monkeypatch.setattr(hub_session, "_send", sending)
    task = asyncio.create_task(call)
    await sent_once.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    (request,) = await asked(hub)
    return request


@pytest.mark.parametrize(
    "error", [binary.AnswerError(ErrorKind.EA_ERROR, "failed"), None], ids=["failed", "unanswered"]
)
async def test_a_read_cancelled_once_sent_is_cancelled_at_the_hub_and_its_late_answer_dropped(
    hub, monkeypatch, error
):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    loop = asyncio.get_running_loop()
    reported = recorded(loop)

    request = await cancelled_once_sent(hub, hub_session, monkeypatch, hub_session.account_info())

    await eventually(lambda: binary.Cancel(request.request_id) in hub.received[-1])
    if error is not None:
        await hub.fail(request, error)
        await eventually(lambda: owner.log.debug.called)
    await hub_session.disconnect()
    await collected(loop)
    assert hub_session._in_flight == {}
    assert not owner.log.warning.called
    assert reported == []


async def test_a_call_unanswered_past_the_sessions_deadline_raises_and_a_late_answer_is_dropped(
    hub, monkeypatch
):
    monkeypatch.setattr(hub_module, "_DEADLINES", {calls.Wait.READ: 0.1})
    monkeypatch.setattr(hub_module, "SESSION_MARGIN_S", 0.05)
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    loop = asyncio.get_running_loop()

    started = loop.time()
    read = asyncio.create_task(hub_session.account_info())
    (request,) = await asked(hub)
    with pytest.raises(ResponseLost):
        await asyncio.wait_for(read, 1)
    waited = loop.time() - started
    await hub.answer(request, account(1))
    await eventually(lambda: owner.log.debug.called)

    assert 0.15 <= waited < 0.3
    assert owner.log.debug.call_args.args[0] == (
        f"hub session: dropping an answer to request {request.request_id}, no longer asked"
    )
    assert not owner.log.warning.called
    await hub_session.disconnect()


async def test_a_busy_moves_the_sessions_deadline_to_its_bound(hub, monkeypatch):
    monkeypatch.setattr(hub_module, "_DEADLINES", {calls.Wait.HISTORY: 0.1})
    monkeypatch.setattr(hub_module, "SESSION_MARGIN_S", 0.05)
    monkeypatch.setattr(calls, "BUSY_MARGIN_S", 0.1)
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(hub_session.copy_ticks_range("EURUSD", 1, 2, 1))
    (request,) = await asked(hub)
    await hub.push(binary.Busy(request.request_id, 1))
    await asyncio.sleep(0.5)
    await hub.answer(request, np.zeros(0, dtype=_TICKS))

    assert len((await asyncio.wait_for(read, 1)).result) == 0
    await hub_session.disconnect()


@pytest.mark.parametrize("call", [Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE, Call.RANGES])
async def test_a_history_call_waits_under_the_history_bound_from_the_moment_it_is_sent(hub, call):
    hub_session = session(hub, Owner())
    await hub_session.connect()
    loop = asyncio.get_running_loop()

    told = loop.time()
    if call is Call.COPY_RATES_RANGE:
        reading = asyncio.create_task(
            hub_session.copy_rates_range("EURUSD", mirror.TIMEFRAME_M1, 1, 2)
        )
        empty = np.zeros(0, dtype=list(BARS.dtype))
    elif call is Call.COPY_TICKS_RANGE:
        reading = asyncio.create_task(hub_session.copy_ticks_range("EURUSD", 1, 2, 1))
        empty = np.zeros(0, dtype=_TICKS)
    else:
        reading = asyncio.create_task(hub_session.ranges("EURUSD"))
        empty = calls.Ranges(1, {})
    (request,) = await asked(hub)
    deadline = hub_session._in_flight[request.request_id].timer.when()
    await hub.answer(request, empty)
    bound = 900 + hub_module.SESSION_MARGIN_S

    await asyncio.wait_for(reading, 1)
    assert bound <= deadline - told < bound + 1
    await hub_session.disconnect()


async def test_a_history_reads_busy_holds_the_sessions_deadline_for_its_whole_bound(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()
    loop = asyncio.get_running_loop()

    read = asyncio.create_task(hub_session.copy_ticks_range("EURUSD", 1, 2, 1))
    (request,) = await asked(hub)
    told = loop.time()
    await hub.push(binary.Busy(request.request_id, calls.HISTORY_BUSY_S))
    await asyncio.sleep(0.1)
    deadline = hub_session._in_flight[request.request_id].timer.when()
    await hub.answer(request, np.zeros(0, dtype=_TICKS))
    bound = calls.HISTORY_BUSY_S + calls.BUSY_MARGIN_S + hub_module.SESSION_MARGIN_S

    assert len((await asyncio.wait_for(read, 1)).result) == 0
    assert bound <= deadline - told < bound + 1
    await hub_session.disconnect()


async def test_a_call_in_flight_when_the_connection_drops_fails_at_once(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    read = asyncio.create_task(hub_session.account_info())
    await asked(hub)
    await hub.connections[0].close()

    with pytest.raises(ResponseLost, match="the hub connection was lost"):
        await asyncio.wait_for(read, 2)
    await hub_session.disconnect()


async def test_arguments_a_call_does_not_take_are_refused_before_anything_is_sent(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    with pytest.raises(ValueError, match="symbol_info.symbol: 7 is not a string"):
        await hub_session.symbol_info(7)
    with pytest.raises(TypeError):
        await hub_session.symbol_info()
    await asyncio.sleep(0.05)
    assert hub.requests() == []
    await hub_session.disconnect()


# ── Commands ──────────────────────────────────────────────────────────────────


def submit_intent(symbol="EURUSD") -> dict:
    """A market buy's submit intent of `symbol`."""
    return {
        "symbol": symbol,
        "magic": 7,
        "comment": "c0ffee",
        "side": CommandSide.BUY,
        "kind": CommandKind.MARKET,
        "volume": 0.1,
        "price": 0.0,
        "trigger": 0.0,
        "expiry": 0,
        "deviation": 20,
    }


def row(request_id, retcode=mirror.TRADE_RETCODE_PLACED, symbol="EURUSD", error=0):
    """One venue action's row: the request the execution EA sent and MT5's result."""
    return binary.CommandResult(
        zeroed(binary.TRADE_REQUEST, symbol=symbol),
        zeroed(binary.TRADE_RESULT, retcode=retcode, request_id=request_id),
        error,
    )


def sent(request_id, retcode=mirror.TRADE_RETCODE_PLACED):
    return [row(request_id, retcode)]


async def test_an_order_carries_its_intent_and_resolves_with_the_rows_that_it_was_sent(
    hub,
):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    order = asyncio.create_task(hub_session.submit(**submit_intent()))
    (request,) = await asked(hub)
    await hub.answer(request, sent(41))
    answered = await asyncio.wait_for(order, 1)

    assert calls.decode_arguments(calls.CALLS[Call.SUBMIT], request) == submit_intent()
    assert answered.result == (row(41),)
    await hub_session.disconnect()
    await hub_session.connect()
    ((_, ids),) = outcomes_asked(await asked(hub, 1, connection=1)).values()
    assert ids == (41,)
    await hub_session.disconnect()


async def test_a_reconnect_asks_the_outcome_of_each_cancel_row_sent_and_none_refused(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    cancel = asyncio.create_task(
        hub_session.cancel(symbol="EURUSD", magic=7, tickets=(5001, 5002, 5003))
    )
    (request,) = await asked(hub)
    await hub.answer(
        request,
        [row(41), row(0, retcode=0, error=4754), row(43)],
    )
    answered = await asyncio.wait_for(cancel, 1)

    assert [command.error for command in answered.result] == [0, 4754, 0]
    await hub_session.disconnect()
    await hub_session.connect()
    ((_, ids),) = outcomes_asked(await asked(hub, 1, connection=1)).values()
    assert ids == (41, 43)
    await hub_session.disconnect()


def request_transaction(
    request_id, symbol="EURUSD", retcode=mirror.TRADE_RETCODE_INVALID_EXPIRATION
):
    """The REQUEST transaction that settles a command: its venue's verdict under its request id."""
    return binary.TradeTransaction(
        zeroed(binary.TRADE_TRANSACTION, type=TransactionType.REQUEST),
        zeroed(binary.TRADE_REQUEST, symbol=symbol),
        zeroed(binary.TRADE_RESULT, retcode=retcode, request_id=request_id),
        zeroed(binary.BRACKET_RECORD),
    )


async def send_orders(hub, hub_session, orders):
    """Has the session send each (request id, symbol) order, answered sent."""
    for sent_count, (request_id, symbol) in enumerate(orders, start=1):
        order = asyncio.create_task(hub_session.submit(**submit_intent(symbol)))
        requests = await asked(hub, sent_count)
        await hub.answer(requests[-1], sent(request_id))
        await asyncio.wait_for(order, 1)


def outcomes_asked(requests) -> dict[str, tuple[binary.Request, tuple]]:
    """Each outcomes request by its symbol, with the request ids it asks."""
    asked_by_symbol = {}
    for request in requests:
        arguments = calls.decode_arguments(calls.CALLS[Call.OUTCOMES], request)
        asked_by_symbol[arguments["symbol"]] = (request, arguments["request_ids"])
    return asked_by_symbol


async def test_a_reconnect_hands_each_outcome_the_execution_ea_holds_as_its_transaction(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await send_orders(
        hub, hub_session, ((41, "EURUSD"), (42, "EURUSD"), (43, "XAUUSD"), (44, "EURUSD"))
    )
    await hub.push(request_transaction(42))
    await eventually(lambda: owner.frames)

    await hub.connections[0].close()
    asked_by_symbol = outcomes_asked(await asked(hub, 2, connection=1))
    await hub.answer(
        asked_by_symbol["EURUSD"][0], [request_transaction(41, retcode=mirror.TRADE_RETCODE_DONE)]
    )
    await hub.answer(asked_by_symbol["XAUUSD"][0], [])
    await eventually(lambda: len(owner.frames) == 2 and owner.log.warning.call_count == 2)

    assert {symbol: ids for symbol, (_, ids) in asked_by_symbol.items()} == {
        "EURUSD": (41, 44),
        "XAUUSD": (43,),
    }
    assert owner.frames == [
        request_transaction(42),
        request_transaction(41, retcode=mirror.TRADE_RETCODE_DONE),
    ]
    await hub.connections[1].close()
    await eventually(lambda: len(hub.received) == 3 and len(hub.received[2]) >= 1)
    await asyncio.sleep(0.1)
    assert hub.requests(connection=2) == []
    await hub_session.disconnect()


async def test_an_outcome_the_execution_ea_no_longer_holds_is_dropped_with_one_warning(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await send_orders(hub, hub_session, ((41, "EURUSD"), (44, "EURUSD")))

    await hub.connections[0].close()
    ((request, _),) = outcomes_asked(await asked(hub, 1, connection=1)).values()
    await hub.answer(request, [])
    await eventually(lambda: owner.log.warning.called)

    assert [call.args[0] for call in owner.log.warning.call_args_list] == [
        "hub session: the execution EA holds no outcome of EURUSD requests 41, 44; dropped"
    ]
    assert owner.frames == []
    await hub_session.disconnect()


async def test_a_connect_after_a_disconnect_asks_the_outcomes_of_the_commands_outstanding(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await send_orders(hub, hub_session, ((41, "EURUSD"),))
    await hub_session.disconnect()

    await hub_session.connect()
    ((request, ids),) = outcomes_asked(await asked(hub, 1, connection=1)).values()
    await hub.answer(request, [request_transaction(41)])
    await eventually(lambda: owner.frames)

    assert ids == (41,)
    assert owner.frames == [request_transaction(41)]
    await hub_session.disconnect()
    await hub_session.connect()
    await eventually(lambda: len(hub.received) == 3 and len(hub.received[2]) >= 1)
    await asyncio.sleep(0.1)
    assert hub.requests(connection=2) == []
    await hub_session.disconnect()


async def test_an_outcome_whose_transaction_arrived_meanwhile_is_not_handed_twice(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await send_orders(hub, hub_session, ((41, "EURUSD"),))

    await hub.connections[0].close()
    ((request, _),) = outcomes_asked(await asked(hub, 1, connection=1)).values()
    await hub.push(request_transaction(41))
    await eventually(lambda: owner.frames)
    await hub.answer(request, [request_transaction(41)])
    await asyncio.sleep(0.1)

    assert owner.frames == [request_transaction(41)]
    assert not owner.log.warning.called
    await hub_session.disconnect()


async def test_an_outcomes_answer_that_does_not_decode_is_logged_and_its_commands_stay_outstanding(
    hub,
):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    await send_orders(hub, hub_session, ((41, "EURUSD"),))
    loop = asyncio.get_running_loop()
    reported = recorded(loop)

    await hub.connections[0].close()
    ((request, _),) = outcomes_asked(await asked(hub, 1, connection=1)).values()
    # An answer's payload opens with its part and last_error, eight bytes; this one carries three.
    await hub.connections[-1].send(
        raw_header(
            binary.FrameKind.ANSWER, b"\x00\x00\x00", flags=3, correlation=request.request_id
        )
    )
    await eventually(lambda: not hub_session._tasks)

    errors = [call.args[0] for call in owner.log.error.call_args_list]
    unanswered = "hub session: the outcomes of EURUSD were not answered: hub session: outcomes: "
    assert [error for error in errors if error.startswith(unanswered)] == [
        f"{unanswered}answer frame: offset 20: part runs past the payload"
    ]
    assert hub_session._outstanding == {41: "EURUSD"}
    await hub_session.disconnect()
    await collected(loop)
    assert reported == []


async def test_a_command_its_transaction_settles_before_its_sender_resumes_is_not_asked_again(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    order = asyncio.create_task(hub_session.submit(**submit_intent()))
    (request,) = await asked(hub)
    count, body = calls.write_result(calls.CALLS[Call.SUBMIT], sent(41))

    # The answer and the transaction that settles it, both taken before the sender resumes.
    hub_session._on_message(
        binary.encode(binary.Answer(request.request_id, 0, True, 0, count, body))
    )
    hub_session._on_message(binary.encode(request_transaction(41)))
    await asyncio.wait_for(order, 1)
    await hub.connections[0].close()
    await eventually(lambda: len(hub.received) == 2 and len(hub.received[1]) >= 1)
    await asyncio.sleep(0.1)

    assert hub.requests(connection=1) == []
    assert owner.frames == [request_transaction(41)]
    await hub_session.disconnect()


async def test_an_order_cancelled_once_sent_and_answered_sent_stays_outstanding(hub, monkeypatch):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    loop = asyncio.get_running_loop()
    reported = recorded(loop)

    request = await cancelled_once_sent(
        hub, hub_session, monkeypatch, hub_session.submit(**submit_intent())
    )
    await hub.answer(request, sent(41))
    await eventually(lambda: 41 in hub_session._outstanding)

    await hub_session.disconnect()
    await collected(loop)
    assert hub_session._outstanding == {41: "EURUSD"}
    assert not owner.log.warning.called
    assert reported == []


async def test_a_resend_a_reconnect_overtakes_does_not_open_the_next_connection_to_requests():
    owner = Owner()
    clock = ControlledLoop(asyncio.get_running_loop())
    hub_session = HubSession(config(1), clock, owner.on_frame, None, owner.log)
    await hub_session.subscribe(Subscription(Stream.TICKS, "EURUSD"))
    socket = HeldSocket(lambda frame: isinstance(frame, binary.Subscribe))
    hub_session._ws = socket

    hub_session._on_reconnected(socket.connection_epoch())
    await socket.holding.wait()
    socket.epoch += 1
    socket.released.set()
    await asyncio.gather(*hub_session._tasks)

    with pytest.raises(ServerUnreachable, match="account_info: not sent:.*reconnecting") as caught:
        await asyncio.wait_for(hub_session.account_info(), SAFETY_TIMEOUT_S)
    assert type(caught.value) is errors.NotSent
    assert not any(isinstance(frame, binary.Request) for frame in socket.sent)
    assert clock.timers == []


async def test_an_answer_of_one_record_in_two_parts_fails_its_call():
    hub_double = HubDouble()
    server = await serve(hub_double.handler, "127.0.0.1", 0)
    hub_double.port = server.sockets[0].getsockname()[1]
    hub_session = session(hub_double, Owner())
    await hub_session.connect()

    account_read = asyncio.create_task(hub_session.account_info())
    (request,) = await asked(hub_double)
    await hub_double.answer(request, account(1), last=False)
    await hub_double.answer(request, account(2), part=1)

    with pytest.raises(ServerUnreachable, match="account_info: a struct answer in 2 parts"):
        await asyncio.wait_for(account_read, 1)
    await hub_session.disconnect()
    server.close()


async def test_a_bar_read_of_a_timeframe_no_series_serves_is_refused_before_it_is_sent(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()

    with pytest.raises(ValueError, match="timeframe 999 has no history series"):
        await asyncio.wait_for(hub_session.copy_rates_range("EURUSD", 999, 1, 2), 1)
    await asyncio.sleep(0.05)
    assert hub.requests() == []
    await hub_session.disconnect()


def raw_header(kind, payload=b"", *, version=binary.VERSION, flags=0, correlation=0, count=0):
    return binary.HEADER.pack(version, kind, flags, correlation, count, len(payload)) + payload


async def test_an_answer_whose_payload_runs_short_fails_its_request_at_once_and_no_other(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    loop = asyncio.get_running_loop()
    account_read = asyncio.create_task(hub_session.account_info())
    tick_read = asyncio.create_task(hub_session.symbol_info_tick("EURUSD"))
    requests = {request.call: request for request in await asked(hub, 2)}
    first, second = requests[Call.ACCOUNT_INFO], requests[Call.SYMBOL_INFO_TICK]

    started = loop.time()
    # An answer's payload opens with its part and last_error, eight bytes; this one carries three.
    await hub.connections[-1].send(
        raw_header(binary.FrameKind.ANSWER, b"\x00\x00\x00", flags=3, correlation=first.request_id)
    )

    with pytest.raises(ProtocolError, match="answer frame: offset 20: part runs past the payload"):
        await asyncio.wait_for(account_read, 1)
    assert loop.time() - started < 0.5
    assert not tick_read.done()
    await hub.answer(second, tick())
    assert (await asyncio.wait_for(tick_read, 1)).result == calls.Tick(**tick())
    assert owner.log.error.call_args.args[0].startswith("hub session: a frame it cannot decode")
    await hub_session.disconnect()


@pytest.mark.parametrize(
    "raw",
    [b"\x02" * 10, raw_header(binary.FrameKind.ACK, version=1)],
    ids=["ten-bytes", "version-1"],
)
async def test_a_frame_whose_header_does_not_decode_fails_every_request_in_flight(hub, raw):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    account_read = asyncio.create_task(hub_session.account_info())
    tick_read = asyncio.create_task(hub_session.symbol_info_tick("EURUSD"))
    await asked(hub, 2)

    await hub.connections[-1].send(raw)

    for read in (account_read, tick_read):
        with pytest.raises(ProtocolError, match="offset 0: "):
            await asyncio.wait_for(read, 1)
    assert len(owner.log.error.call_args_list) == 1
    await hub_session.disconnect()


async def test_an_undecodable_stream_frame_fails_nothing_and_the_session_answers_on(hub):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    account_read = asyncio.create_task(hub_session.account_info())
    (request,) = await asked(hub)

    # A tick frame counting one tick and carrying none.
    await hub.connections[-1].send(raw_header(binary.FrameKind.TICK, b"\x01\x00X", count=1))
    await hub.answer(request, account(3))

    assert (await asyncio.wait_for(account_read, 1)).result.login == 3
    assert owner.frames == []
    assert owner.log.error.call_args.args[0].startswith("hub session: a frame it cannot decode")
    await hub_session.disconnect()


# ── Pacing ────────────────────────────────────────────────────────────────────


# The header version before history completion metadata.
PREVIOUS_VERSION = 3


def ticks_of(*msc):
    return np.array([tuple(tick(n).values()) for n in msc], dtype=_TICKS)


def receipts(hub) -> list:
    return [frame for frame in hub.received[-1] if isinstance(frame, binary.Receipt)]


async def test_each_part_is_confirmed_as_it_is_taken_and_the_caller_gets_the_joined_result(hub):
    hub_session = session(hub, Owner())
    await hub_session.connect()
    read = asyncio.create_task(
        hub_session.copy_ticks_range("EURUSD", 1_752_570_000, 1_752_570_060, 1)
    )
    (request,) = await asked(hub)

    await hub.answer(request, ticks_of(1), last=False)
    await eventually(lambda: len(receipts(hub)) == 1)
    assert not read.done()
    await hub.answer(request, ticks_of(2, 3), part=1)
    answered = await asyncio.wait_for(read, 1)
    await eventually(lambda: len(receipts(hub)) == 2)

    assert receipts(hub) == [
        binary.Receipt(request.request_id, 0),
        binary.Receipt(request.request_id, 1),
    ]
    assert answered.result.dtype == np.dtype(list(mirror.TICKS.dtype))
    assert answered.result["time_msc"].tolist() == [
        1_752_570_000_001,
        1_752_570_000_002,
        1_752_570_000_003,
    ]
    await hub_session.disconnect()


class ControlledLoop:
    """The running loop, but for the timers a session arms, which run on a clock the test moves."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._now = 0.0
        self.timers: list[asyncio.TimerHandle] = []

    def __getattr__(self, name):
        return getattr(self._loop, name)

    def call_later(self, delay, callback, *args) -> asyncio.TimerHandle:
        timer = asyncio.TimerHandle(self._now + delay, callback, args, self._loop)
        self.timers.append(timer)
        return timer

    async def advance(self, seconds: float) -> None:
        """Moves the clock on, runs every timer due by then, and lets what they woke run."""
        self._now += seconds
        for timer in sorted(self.timers, key=asyncio.TimerHandle.when):
            if timer.when() <= self._now:
                self.timers.remove(timer)
                if not timer.cancelled():
                    timer._run()
        for _ in range(5):
            await asyncio.sleep(0)


async def test_a_reads_deadline_stands_from_each_confirmed_part_not_from_its_request(hub):
    loop = ControlledLoop(asyncio.get_running_loop())
    owner = Owner()
    hub_session = HubSession(config(hub.port), loop, owner.on_frame, owner.on_reconnect, owner.log)
    await hub_session.connect()
    bound = calls.HISTORY_BUSY_S + hub_module.SESSION_MARGIN_S
    read = asyncio.create_task(
        hub_session.copy_ticks_range("EURUSD", 1_752_570_000, 1_752_570_060, 1)
    )
    (request,) = await asked(hub)

    # Each part comes just inside the bound counted from the part before it.
    for part in range(3):
        await loop.advance(bound - 0.001)
        assert not read.done()
        await hub.answer(request, ticks_of(part), part=part, last=False)
        await eventually(lambda part=part: len(receipts(hub)) == part + 1)
    # Silent past the bound from its last confirmed part, the read fails then and not before.
    await loop.advance(bound - 0.001)
    assert not read.done()
    await loop.advance(0.002)

    with pytest.raises(ResponseLost, match="unanswered past the session's deadline"):
        await asyncio.wait_for(read, 1)
    await hub_session.disconnect()


async def test_a_collecting_read_cancelled_after_a_part_releases_its_flight_and_drops_the_rest(
    hub,
):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    loop = asyncio.get_running_loop()
    reported = recorded(loop)
    read = asyncio.create_task(
        hub_session.copy_ticks_range("EURUSD", 1_752_570_000, 1_752_570_060, 1)
    )
    (request,) = await asked(hub)
    await hub.answer(request, ticks_of(1), last=False)
    await eventually(lambda: len(receipts(hub)) == 1)

    read.cancel()
    with pytest.raises(asyncio.CancelledError):
        await read
    await eventually(lambda: binary.Cancel(request.request_id) in hub.received[-1])
    await hub.answer(request, ticks_of(2), part=1)
    await eventually(lambda: owner.log.debug.called)
    # The connection serves the next read, its answer taken and confirmed as the first's was not.
    hub.answers[Call.ACCOUNT_INFO] = [account(7)]
    answered = await asyncio.wait_for(hub_session.account_info(), 1)

    assert answered.result.login == 7
    assert receipts(hub) == [binary.Receipt(request.request_id, 0)]
    assert not owner.log.warning.called
    await hub_session.disconnect()
    await collected(loop)
    assert reported == []


@pytest.mark.parametrize("never_asked", ["zero", "next"])
async def test_every_late_part_of_a_cancelled_read_is_ignored_and_one_never_asked_fails_the_reads(
    hub, never_asked
):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()
    read = asyncio.create_task(
        hub_session.copy_ticks_range("EURUSD", 1_752_570_000, 1_752_570_060, 1)
    )
    (request,) = await asked(hub)
    await hub.answer(request, ticks_of(1), last=False)
    await eventually(lambda: len(receipts(hub)) == 1)
    read.cancel()
    with pytest.raises(asyncio.CancelledError):
        await read
    await eventually(lambda: binary.Cancel(request.request_id) in hub.received[-1])

    # Two parts written before the hub took the cancel: both are ignored, unconfirmed.
    await hub.answer(request, ticks_of(2), part=1, last=False)
    await hub.answer(request, ticks_of(3), part=2)
    hub.answers[Call.ACCOUNT_INFO] = [account(7)]
    answered = await asyncio.wait_for(hub_session.account_info(), 1)
    assert answered.result.login == 7
    assert receipts(hub) == [binary.Receipt(request.request_id, 0)]
    assert not owner.log.warning.called
    assert not owner.log.error.called

    # An answer to a request the session never asked fails the reads in flight.
    pending = asyncio.create_task(hub_session.symbol_info_tick("EURUSD"))
    *_, ticked = await asked(hub, 3)
    if never_asked == "zero":
        never = binary.Request(0, Call.ACCOUNT_INFO, 0, b"")
    else:
        never = binary.Request(ticked.request_id + 1, Call.ACCOUNT_INFO, 0, b"")
    await hub.answer(never, account(8))
    with pytest.raises(ProtocolError, match="never asked"):
        await asyncio.wait_for(pending, 1)
    await hub_session.disconnect()


async def test_a_command_cancelled_once_sent_is_not_cancelled_at_the_hub(hub, monkeypatch):
    owner = Owner()
    hub_session = session(hub, owner)
    await hub_session.connect()

    request = await cancelled_once_sent(
        hub, hub_session, monkeypatch, hub_session.submit(**submit_intent())
    )
    await hub.answer(request, sent(41))
    await hub.push(request_transaction(99))
    await eventually(lambda: owner.frames == [request_transaction(99)], timeout=SAFETY_TIMEOUT_S)
    hub.answers[Call.OUTCOMES] = [[request_transaction(41)]]
    await hub_session.ask_outstanding()

    (outcome,) = hub.asked(Call.OUTCOMES)
    assert outcomes_asked([outcome]) == {"EURUSD": (outcome, (41,))}
    assert owner.frames == [request_transaction(99), request_transaction(41)]
    assert not any(isinstance(frame, binary.Cancel) for frame in hub.received[-1])
    await hub_session.disconnect()


async def test_a_consumer_on_the_previous_wire_version_is_refused_at_its_hello(tmp_path):
    clock = BrokerClock(ZoneInfo("America/New_York"), timedelta(hours=7))
    hub = Hub(clock, read_hub_settings({}))
    server = await serve_hub(hub, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    hello = binary.encode(binary.AdapterHello())
    previous = bytes([PREVIOUS_VERSION]) + hello[1:]

    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(previous)
        refusal = binary.decode(await asyncio.wait_for(ws.recv(), 1), Sender.HUB)
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await asyncio.wait_for(ws.recv(), 1)

    assert refusal == binary.Refusal(
        f"offset 0: version {PREVIOUS_VERSION} is not {binary.VERSION}"
    )
    assert closed.value.rcvd.code == 1002
    server.close()
