"""The EA's half of the hub protocol, which only MQL5 speaks in production, and a fake EA on a real
websockets connection."""

import asyncio
from dataclasses import dataclass

import numpy as np
import websockets

from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.binary import FrameKind, Reader, Writer
from mt5connector.server.wire.history_result import HistoryRows
from mt5connector.server.wire.push_wire import ChartRole, CommandKind, CommandSide, Role

_RATES = np.dtype(list(mirror.RATES.dtype))
_TICKS = np.dtype(list(mirror.TICKS.dtype))


def tick_rows(*records):
    return np.array(
        [tuple(record[name] for name in mirror.TICKS.names) for record in records], dtype=_TICKS
    )


def assert_frame_equal(actual, expected):
    assert type(actual) is type(expected)
    if isinstance(expected, binary.Ticks):
        assert actual.symbol == expected.symbol
        np.testing.assert_array_equal(actual.ticks, expected.ticks)
    else:
        assert actual == expected


def frame(
    kind: FrameKind, payload: bytes, *, correlation=0, count=0, flags=0, version=binary.VERSION
) -> bytes:
    return binary.HEADER.pack(version, kind, flags, correlation, count, len(payload)) + payload


def encode_ea(sent) -> bytes:
    """An EA-sent frame's bytes, laid out as the MQL5 EA packs it."""
    writer = Writer()
    if isinstance(sent, binary.EaHello):
        writer.string(Role.EA)
        writer.string(sent.chart_role)
        writer.string(sent.symbol)
        return frame(FrameKind.HELLO, writer.payload())
    elif isinstance(sent, binary.ChartOpened):
        writer.string(sent.chart_role)
        writer.string(sent.symbol)
        return frame(FrameKind.CHART_OPENED, writer.payload())
    elif isinstance(sent, binary.ChartFailed):
        writer.string(sent.chart_role)
        writer.string(sent.symbol)
        writer.i32(sent.error)
        return frame(FrameKind.CHART_FAILED, writer.payload())
    elif isinstance(sent, binary.ChartKept):
        writer.string(sent.chart_role)
        writer.string(sent.symbol)
        writer.i32(sent.positions)
        writer.i32(sent.orders)
        return frame(FrameKind.CHART_KEPT, writer.payload())
    elif isinstance(sent, binary.RatesBar):
        writer.string(sent.symbol)
        writer.i32(sent.timeframe)
        binary.write_pod(writer, binary.RATES, mirror.RATES, sent.rates)
        return frame(FrameKind.BAR, writer.payload())
    elif isinstance(sent, binary.ServerTime):
        writer.string(sent.symbol)
        writer.i64(sent.trade_server)
        writer.i64(sent.current)
        writer.i64(sent.gmt)
        writer.boolean(sent.connected)
        return frame(FrameKind.SERVER_TIME, writer.payload())
    elif isinstance(sent, binary.ChartStatus):
        writer.u32(sent.count)
        writer.u32(sent.capacity)
        writer.u32(sent.refused_at)
        return frame(FrameKind.CHART_STATUS, writer.payload())
    elif isinstance(sent, binary.Commissions):
        writer.string(sent.symbol)
        binary.write_schedule(writer, sent.schedule)
        return frame(FrameKind.COMMISSIONS, writer.payload())
    elif isinstance(sent, binary.Sessions):
        writer.string(sent.symbol)
        binary.write_sessions(writer, sent.sessions)
        return frame(FrameKind.SESSIONS, writer.payload())
    else:
        # A tick, a transaction, an answer and a busy: the layouts the hub sends a consumer.
        return binary.encode(sent)


def decode_to_ea(data: bytes):
    """A frame the hub sent an EA."""
    version, code, flags, correlation, count, length = binary.HEADER.unpack_from(data)
    assert version == binary.VERSION and length == len(data) - binary.HEADER.size
    reader = Reader(data, binary.HEADER.size)
    kind = FrameKind(code)
    if kind is FrameKind.WANTED:
        symbol = reader.string("symbol")
        ticks = reader.boolean("ticks")
        decoded = binary.Wanted(symbol, ticks, tuple(reader.i32("tf") for _ in range(count)))
    elif kind is FrameKind.OPEN_CHART:
        decoded = binary.OpenChart(ChartRole(reader.string("role")), reader.string("symbol"))
    elif kind is FrameKind.CLOSE_CHART:
        decoded = binary.CloseChart(ChartRole(reader.string("role")), reader.string("symbol"))
    elif kind is FrameKind.DUPLICATE:
        decoded = binary.Duplicate(ChartRole(reader.string("role")), reader.string("symbol"))
    elif kind is FrameKind.REQUEST:
        decoded = binary.Request(correlation, reader.u16("call"), count, reader.rest())
    elif kind is FrameKind.ERROR:
        decoded = binary.Refusal(reader.string("message"))
    elif kind is FrameKind.RECEIPT:
        decoded = binary.Receipt(correlation, reader.u32("part"))
    elif kind is FrameKind.CANCEL:
        decoded = binary.Cancel(correlation)
    else:
        raise AssertionError(f"the hub sent an EA a {kind.name} frame")
    reader.done()
    return decoded


def arguments_of(request: binary.Request) -> tuple[calls.Call, dict]:
    row = calls.CALLS[calls.Call(request.call)]
    return row.call, calls.decode_arguments(row, request)


def ea_result(call: calls.Call, value):
    """The count and bytes of an EA's answer part: rows as the EA packs them, and a ranges answer,
    `value` its MaxBars and its (timeframe, floor) pairs, as the MaxBars then each pair."""
    row = calls.CALLS[call]
    boundary = 2_000_000_000_000_000_000
    history = value if isinstance(value, HistoryRows) else HistoryRows(value, boundary)
    if row.shape in (calls.Shape.RATES, calls.Shape.TICKS):
        value = history.rows
    if row.shape is calls.Shape.RATES:
        rows = np.array([tuple(r[name] for name in mirror.RATES.names) for r in value], _RATES)
        count, body = len(rows), rows.tobytes()
    elif row.shape is calls.Shape.TICKS:
        rows = np.array([tuple(r[name] for name in mirror.TICKS.names) for r in value], _TICKS)
        count, body = len(rows), rows.tobytes()
    elif row.shape is calls.Shape.RANGES:
        maxbars, floors, *first_tick = value
        writer = Writer()
        writer.i64(maxbars)
        writer.i64(first_tick[0] if first_tick else 0)
        for timeframe, floor in floors:
            writer.i32(timeframe)
            writer.i64(floor)
        count, body = len(floors), writer.payload()
    else:
        count, body = calls.write_result(row, value)
    if row.shape in (calls.Shape.RATES, calls.Shape.TICKS):
        writer = Writer()
        writer.i64(2_000_000_000)
        writer.i64(history.served_through)
        writer.u32(len(history.generated_minutes))
        for minute in history.generated_minutes:
            writer.i64(minute)
        writer.raw(body)
        body = writer.payload()
    return count, body


def answer(request_id: int, call: calls.Call, value, *, part=0, last=True, last_error=0):
    count, body = ea_result(call, value)
    return binary.Answer(request_id, part, last, last_error, count, body)


@dataclass
class FakeEa:
    """An EA on a real connection to the hub."""

    ws: object
    chart_role: ChartRole
    symbol: str
    # Frames `received` passes over, once `ignore` has started draining the connection.
    ignored: frozenset = frozenset()
    _kept: asyncio.Queue | None = None
    _pump: asyncio.Task | None = None

    def ignore(self, frames: frozenset) -> None:
        """Passes over `frames` from now on, reading every frame as it arrives so that frames
        repeated while the test reads nothing never hold back the hub's sends."""
        self.ignored = frames
        self._kept = asyncio.Queue()

        async def pump():
            try:
                async for raw in self.ws:
                    frame = decode_to_ea(raw)
                    if frame not in self.ignored:
                        self._kept.put_nowait(frame)
            except websockets.ConnectionClosed as closed:
                self._kept.put_nowait(closed)
            else:
                self._kept.put_nowait(websockets.ConnectionClosedOK(None, None))

        self._pump = asyncio.create_task(pump())

    @classmethod
    async def connect(cls, port: int, chart_role: ChartRole, symbol: str) -> "FakeEa":
        ws = await websockets.connect(f"ws://127.0.0.1:{port}")
        await ws.send(encode_ea(binary.EaHello(chart_role, symbol)))
        return cls(ws, chart_role, symbol)

    async def send(self, sent) -> None:
        await self.ws.send(encode_ea(sent))

    async def received(self, timeout=1.0):
        if self._kept is None:
            return decode_to_ea(await asyncio.wait_for(self.ws.recv(), timeout=timeout))
        else:
            frame = await asyncio.wait_for(self._kept.get(), timeout=timeout)
            if isinstance(frame, websockets.ConnectionClosed):
                self._kept.put_nowait(frame)
                raise frame
            return frame

    async def request(self, timeout=1.0) -> binary.Request:
        """The next request the hub sends, skipping its wanted frames."""
        while True:
            received = await self.received(timeout)
            if isinstance(received, binary.Request):
                return received

    async def close(self) -> None:
        await self.ws.close()


def zeroed(layout: binary.Layout, **values) -> dict[str, object]:
    """A record of the layout with every member zero, as MQL5 initialises a struct, but `values`."""
    record = {}
    for name in layout.fields:
        member = next(member for member in layout.members if member.name == name)
        if member.declared is None or member.declared is mirror.MqlType.STRING:
            record[name] = ""
        elif member.declared is mirror.MqlType.DOUBLE:
            record[name] = 0.0
        elif member.declared is mirror.MqlType.BOOL:
            record[name] = False
        else:
            record[name] = 0
    return record | values


def submit_intent(symbol="EURUSD", comment="c0ffee", **fields) -> dict[str, object]:
    """A market buy's submit intent, as a consumer asks it, but `fields`."""
    return {
        "symbol": symbol,
        "magic": 7,
        "comment": comment,
        "side": CommandSide.BUY,
        "kind": CommandKind.MARKET,
        "volume": 0.01,
        "price": 0.0,
        "trigger": 0.0,
        "expiry": 0,
        "deviation": 20,
    } | fields


def command_row(
    request_id: int,
    retcode=mirror.TRADE_RETCODE_PLACED,
    *,
    symbol="EURUSD",
    error=0,
    **request,
) -> binary.CommandResult:
    """One venue action the execution EA answers: the request it sent and MT5's result."""
    return binary.CommandResult(
        zeroed(binary.TRADE_REQUEST, symbol=symbol, **request),
        zeroed(binary.TRADE_RESULT, retcode=retcode, request_id=request_id),
        error,
    )
