"""The hub's call registry: every call a consumer asks, its arguments with their wire types, the
shape of its answer, the role of the EA that serves it — none for a call the hub answers itself —
and the deadline it waits under; and the codecs of a call's arguments and of its answer's
results."""

import struct
from collections import namedtuple
from dataclasses import dataclass
from enum import IntEnum, StrEnum

import numpy as np

from . import binary, mirror
from .binary import CodecError, Reader, Writer
from .history_result import (
    HistoryRows,
    NativeHistoryRows,
    join_history,
    read_history,
    write_history,
)
from .history_wire import BARS, TICK_TIMEFRAME, Series, bar_series
from .push_wire import BracketKind, ChartRole, CommandKind, CommandSide, CommandSlot

# The deadlines a request waits under, which bind the hub and the session alike: a read's answer, a
# command's answer that it was sent, and the margin past a busy's bound.
READ_DEADLINE_S = 5.0
COMMAND_DEADLINE_S = 1.0
BUSY_MARGIN_S = 10.0
# The request id of a busy for the whole EA, which no request carries: the hub numbers its requests
# from 1.
EA_BUSY_ID = 0
# A history request's deadline: its EA serves one request at a time, each a measurement and reads
# that can take minutes, so a request waits behind those queued before it.
HISTORY_BUSY_S = 900
# How long a deferred request waits before it is asked again, by default.
RETRY_AFTER_S = 1.0
# The most result bytes an EA's answer part carries, which keeps its frame within the hub's 1 MiB
# message limit.
PART_BYTES = 1_000_000

_TICKS = np.dtype(list(mirror.TICKS.dtype))
_RATES = np.dtype(list(mirror.RATES.dtype))
_BARS = np.dtype(list(BARS.dtype))
_U32_MAX = 0xFFFFFFFF
_U64_MAX = 0xFFFFFFFFFFFFFFFF
_U64 = struct.Struct("<Q")


class Call(IntEnum):
    """A call, by the code its request carries."""

    ACCOUNT_INFO = 1
    TERMINAL_INFO = 2
    SYMBOLS_GET = 3
    SYMBOL_INFO = 6
    SYMBOL_INFO_TICK = 7
    POSITIONS_GET = 8
    ORDERS_GET = 9
    HISTORY_ORDERS_GET = 10
    HISTORY_DEALS_GET = 11
    COPY_RATES_RANGE = 13
    COPY_TICKS_RANGE = 15
    RANGES = 17
    OUTCOMES = 18
    COMMISSION_SCHEDULE = 19
    TRADING_SESSIONS = 20
    SYMBOL_MARGIN_RATE = 21
    HISTORY_DEALS_RECOVER = 22
    SUBMIT = 23
    CLOSE = 24
    BRACKET = 25
    MODIFY = 26
    CANCEL = 27
    BRACKETS = 28


class ArgType(StrEnum):
    """How an argument travels."""

    INTEGER = "integer"
    STRING = "string"
    # An int64 of epoch seconds: true UTC from a consumer, the broker's clock to the EA.
    EPOCH = "epoch"
    DOUBLE = "double"
    # A count, then each MQL5 request id as a uint32.
    REQUEST_IDS = "request_ids"
    # A count, then each order ticket as a uint64.
    TICKETS = "tickets"
    # Exact history-window bounds, on UTC to the hub and on the broker clock to the EA.
    EPOCH_NS = "epoch_nanoseconds"


_SYMBOL_ACCOUNT_CALLS = frozenset({Call.POSITIONS_GET, Call.ORDERS_GET, Call.SYMBOL_MARGIN_RATE})


class Shape(StrEnum):
    """What an answer's records are."""

    # One record of the call's layout, or a record per row.
    STRUCT = "struct"
    STRUCTS = "structs"
    # One MqlTick, or MqlTicks, as StructToCharArray packs them.
    TICK = "tick"
    TICKS = "ticks"
    # MqlRates from the EA; to a consumer each bar with its close.
    RATES = "rates"
    RANGES = "ranges"
    SCHEDULE = "schedule"
    SESSIONS = "sessions"
    # Records of the three structs one OnTradeTransaction call receives, back to back.
    TRANSACTIONS = "transactions"
    # An order intent's CommandResult per venue action.
    COMMAND_RESULTS = "command_results"
    # A position per record, its levels then the bracket requests not yet shown by it.
    BRACKETS = "brackets"


# The shapes of a result of rows, which alone travels in parts.
_ROWS = frozenset(
    {
        Shape.STRUCTS,
        Shape.TICKS,
        Shape.RATES,
        Shape.TRANSACTIONS,
        Shape.COMMAND_RESULTS,
        Shape.BRACKETS,
    }
)


class Wait(StrEnum):
    """Which deadline a call waits under."""

    READ = "read"
    COMMAND = "command"
    HISTORY = "history"


@dataclass(frozen=True)
class Argument:
    name: str
    type: ArgType
    required: bool
    # The push_wire enum an integer argument's value is a member of.
    enum: type[IntEnum] | None = None


@dataclass(frozen=True)
class Row:
    """A call's wire contract, routing role and the EA roles that can serve it."""

    call: Call
    arguments: tuple[Argument, ...]
    shape: Shape
    role: ChartRole | None
    wait: Wait
    layout: binary.Layout | None = None
    # The argument sets of which a call carries at least one in full.
    forms: tuple[tuple[str, ...], ...] = ()
    roles: frozenset[ChartRole] = frozenset()

    def __post_init__(self):
        if self.role is not None:
            object.__setattr__(self, "roles", self.roles | {self.role})


@dataclass(frozen=True)
class SeriesRange:
    """A first bar close or tick minute in UTC seconds, its measurement time and generation."""

    floor: int
    measured_at: int
    generation: int


@dataclass(frozen=True)
class Ranges:
    """A symbol's available floors and first real tick."""

    maxbars: int
    series: dict[Series, SeriesRange]
    first_tick: int = 0


@dataclass(frozen=True)
class MeasuredFloors:
    """The terminal's MaxBars, first real tick and measured floors, in broker seconds."""

    maxbars: int
    floors: dict[Series, int]
    first_tick: int = 0


_ARG_TYPES = {
    mirror.ParamKind.INT: ArgType.INTEGER,
    mirror.ParamKind.STR: ArgType.STRING,
    mirror.ParamKind.DATETIME: ArgType.EPOCH,
}
_SYMBOL = Argument("symbol", ArgType.STRING, required=True)
_MAGIC = Argument("magic", ArgType.INTEGER, required=True)
_COMMENT = Argument("comment", ArgType.STRING, required=True)
_SIDE = Argument("side", ArgType.INTEGER, required=True, enum=CommandSide)
_KIND = Argument("kind", ArgType.INTEGER, required=True, enum=CommandKind)
_VOLUME = Argument("volume", ArgType.DOUBLE, required=True)
_PRICE = Argument("price", ArgType.DOUBLE, required=True)
_TRIGGER = Argument("trigger", ArgType.DOUBLE, required=True)
# True-UTC epoch seconds a pending order expires at; 0 is good till cancelled.
_EXPIRY = Argument("expiry", ArgType.EPOCH, required=True)
_DEVIATION = Argument("deviation", ArgType.INTEGER, required=True)
# A position's identifier, which outlives the ticket the venue holds it under.
_POSITION = Argument("position", ArgType.INTEGER, required=True)


def _package(call: Call, name: mirror.FunctionName, role: ChartRole, wait: Wait) -> Row:
    """The row of a call that is one package function, its arguments and answer as the inventory
    declares them."""
    function = mirror.FUNCTIONS[name]
    arguments = []
    for param in function.params:
        kind = _ARG_TYPES[param.kind]
        if kind is ArgType.EPOCH and call in (Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE):
            kind = ArgType.EPOCH_NS
        arguments.append(Argument(param.name, kind, param.required))
    struct_layout = None
    if name is mirror.FunctionName.SYMBOLS_GET:
        shape = Shape.STRUCTS
        struct_layout = binary.SYMBOL_LISTING
    elif function.result is mirror.ResultKind.STRUCT and function.struct is mirror.StructName.TICK:
        shape = Shape.TICK
    elif function.result is mirror.ResultKind.STRUCT:
        shape = Shape.STRUCT
        struct_layout = binary.layout(mirror.STRUCTS[function.struct])
    elif function.result is mirror.ResultKind.STRUCTS:
        shape = Shape.STRUCTS
        struct_layout = binary.layout(mirror.STRUCTS[function.struct])
    elif function.array is mirror.ArrayName.TICKS:
        shape = Shape.TICKS
    else:
        shape = Shape.RATES
    return Row(
        call,
        tuple(arguments),
        shape,
        role,
        wait,
        struct_layout,
        function.forms,
        roles=frozenset({ChartRole.PUBLISHER}) if call in _SYMBOL_ACCOUNT_CALLS else frozenset(),
    )


CALLS: dict[Call, Row] = {
    row.call: row
    for row in (
        _package(Call.ACCOUNT_INFO, mirror.FunctionName.ACCOUNT_INFO, ChartRole.ACCOUNT, Wait.READ),
        _package(
            Call.TERMINAL_INFO, mirror.FunctionName.TERMINAL_INFO, ChartRole.ACCOUNT, Wait.READ
        ),
        _package(Call.SYMBOLS_GET, mirror.FunctionName.SYMBOLS_GET, ChartRole.ACCOUNT, Wait.READ),
        _package(Call.SYMBOL_INFO, mirror.FunctionName.SYMBOL_INFO, ChartRole.PUBLISHER, Wait.READ),
        _package(
            Call.SYMBOL_INFO_TICK,
            mirror.FunctionName.SYMBOL_INFO_TICK,
            ChartRole.PUBLISHER,
            Wait.READ,
        ),
        _package(
            Call.POSITIONS_GET, mirror.FunctionName.POSITIONS_GET, ChartRole.ACCOUNT, Wait.READ
        ),
        _package(Call.ORDERS_GET, mirror.FunctionName.ORDERS_GET, ChartRole.ACCOUNT, Wait.READ),
        _package(
            Call.HISTORY_ORDERS_GET,
            mirror.FunctionName.HISTORY_ORDERS_GET,
            ChartRole.ACCOUNT,
            Wait.READ,
        ),
        _package(
            Call.HISTORY_DEALS_GET,
            mirror.FunctionName.HISTORY_DEALS_GET,
            ChartRole.ACCOUNT,
            Wait.READ,
        ),
        _package(
            Call.COPY_RATES_RANGE,
            mirror.FunctionName.COPY_RATES_RANGE,
            ChartRole.HISTORY,
            Wait.HISTORY,
        ),
        _package(
            Call.COPY_TICKS_RANGE,
            mirror.FunctionName.COPY_TICKS_RANGE,
            ChartRole.HISTORY,
            Wait.HISTORY,
        ),
        # The history EA answers its symbol's floors, which the hub keeps and stamps.
        Row(
            Call.RANGES,
            (_SYMBOL,),
            Shape.RANGES,
            ChartRole.HISTORY,
            Wait.HISTORY,
        ),
        # The execution EA answers each request id the symbol's outcome ring holds with its REQUEST
        # transaction.
        Row(
            Call.OUTCOMES,
            (_SYMBOL, Argument("request_ids", ArgType.REQUEST_IDS, required=True)),
            Shape.TRANSACTIONS,
            ChartRole.EXECUTION,
            Wait.READ,
        ),
        Row(Call.COMMISSION_SCHEDULE, (_SYMBOL,), Shape.SCHEDULE, None, Wait.READ),
        Row(Call.TRADING_SESSIONS, (_SYMBOL,), Shape.SESSIONS, None, Wait.READ),
        _package(
            Call.SYMBOL_MARGIN_RATE,
            mirror.FunctionName.SYMBOL_MARGIN_RATE,
            ChartRole.ACCOUNT,
            Wait.READ,
        ),
        # A position's deals, read on its symbol's history chart so the read never queues behind an
        # order on a publisher or an account read on the spawner.
        Row(
            Call.HISTORY_DEALS_RECOVER,
            (Argument("position", ArgType.INTEGER, required=True), _SYMBOL),
            Shape.STRUCTS,
            ChartRole.HISTORY,
            Wait.READ,
            binary.layout(mirror.STRUCTS[mirror.StructName.TRADE_DEAL]),
        ),
        # The order intents, the connector's own command contract: each names what it acts on by
        # the id that identifies it exactly, and the execution EA translates it into the venue's
        # requests, a CommandResult per venue action.
        Row(
            Call.SUBMIT,
            (
                _SYMBOL,
                _MAGIC,
                _COMMENT,
                _SIDE,
                _KIND,
                _VOLUME,
                _PRICE,
                _TRIGGER,
                _EXPIRY,
                _DEVIATION,
            ),
            Shape.COMMAND_RESULTS,
            ChartRole.EXECUTION,
            Wait.COMMAND,
        ),
        Row(
            Call.CLOSE,
            (_SYMBOL, _MAGIC, _COMMENT, _POSITION, _SIDE, _VOLUME, _DEVIATION),
            Shape.COMMAND_RESULTS,
            ChartRole.EXECUTION,
            Wait.COMMAND,
        ),
        # An exit's id is its position, slot and generation; sl and tp are both levels the position
        # is set to, and expected_sl and expected_tp those it is expected to hold, 0 none. The kind
        # and an amend's volume complete the EA's record of the request.
        Row(
            Call.BRACKET,
            (
                _SYMBOL,
                _MAGIC,
                _POSITION,
                Argument("slot", ArgType.INTEGER, required=True, enum=CommandSlot),
                Argument("generation", ArgType.INTEGER, required=True),
                Argument("sl", ArgType.DOUBLE, required=True),
                Argument("tp", ArgType.DOUBLE, required=True),
                Argument("expected_sl", ArgType.DOUBLE, required=True),
                Argument("expected_tp", ArgType.DOUBLE, required=True),
                Argument("kind", ArgType.INTEGER, required=True, enum=BracketKind),
                Argument("volume", ArgType.DOUBLE, required=True),
            ),
            Shape.COMMAND_RESULTS,
            ChartRole.EXECUTION,
            Wait.COMMAND,
        ),
        Row(
            Call.MODIFY,
            (
                _SYMBOL,
                _MAGIC,
                Argument("ticket", ArgType.INTEGER, required=True),
                _KIND,
                _PRICE,
                _TRIGGER,
                _EXPIRY,
            ),
            Shape.COMMAND_RESULTS,
            ChartRole.EXECUTION,
            Wait.COMMAND,
        ),
        Row(
            Call.CANCEL,
            (_SYMBOL, _MAGIC, Argument("tickets", ArgType.TICKETS, required=True)),
            Shape.COMMAND_RESULTS,
            ChartRole.EXECUTION,
            Wait.COMMAND,
        ),
        # The execution EA answers every open position of the symbol, whatever its magic, with the
        # levels it holds and the EA's bracket requests for it the position does not show yet, in
        # one snapshot.
        Row(Call.BRACKETS, (_SYMBOL,), Shape.BRACKETS, ChartRole.EXECUTION, Wait.READ),
    )
}

# The records a session hands back for a struct, by its layout's name.
STRUCT_TYPES: dict[str, type] = {
    row.layout.name: namedtuple(row.layout.name, row.layout.fields)
    for row in CALLS.values()
    if row.layout is not None
}
Tick = namedtuple("Tick", mirror.TICKS.names)
BracketEntry = namedtuple("BracketEntry", binary.BRACKET_ENTRY.fields)
BracketPosition = namedtuple("BracketPosition", (*binary.BRACKET_POSITION.fields, "entries"))
SymbolMarginRate = STRUCT_TYPES[mirror.StructName.SYMBOL_MARGIN_RATE]


def routed_symbol(row: Row, arguments: dict[str, object]) -> str | None:
    """The symbol a request is of: the one whose EA serves it or whose relays answer it, and an
    order's own; None for account reads."""
    if row.call in _SYMBOL_ACCOUNT_CALLS:
        return arguments.get("symbol")
    elif row.role is ChartRole.ACCOUNT:
        return None
    else:
        return arguments["symbol"]


# ── Arguments ─────────────────────────────────────────────────────────────────


def encode_arguments(row: Row, arguments: dict[str, object]) -> tuple[int, bytes]:
    """The count and the bytes of a request's arguments, each by its index in the row; raises
    ValueError for an argument the row does not take, one of the wrong type, or a missing one."""
    known = {argument.name for argument in row.arguments}
    unknown = sorted(set(arguments) - known)
    if unknown:
        raise ValueError(f"{row.call.name.lower()}: unknown argument: {', '.join(unknown)}")
    refusal = _arguments_refusal(row, set(arguments))
    if refusal is not None:
        raise ValueError(refusal)
    writer = Writer()
    count = 0
    for index, argument in enumerate(row.arguments):
        if argument.name in arguments:
            writer.u8(index)
            _write_argument(writer, row, argument, arguments[argument.name])
            count += 1
    return count, writer.payload()


def decode_arguments(row: Row, request: binary.Request) -> dict[str, object]:
    """The arguments a request carries; raises CodecError for any out of the row's layout, a missing
    one, or none of its forms."""
    reader = Reader(request.arguments)
    arguments: dict[str, object] = {}
    last = -1
    for _ in range(request.count):
        at = reader.offset
        index = reader.u8("argument index")
        if not last < index < len(row.arguments):
            raise CodecError(f"argument offset {at}: index {index} is out of order or range")
        last = index
        argument = row.arguments[index]
        arguments[argument.name] = _read_argument(reader, argument)
        members = argument.enum
        if members is not None:
            try:
                arguments[argument.name] = members(arguments[argument.name])
            except ValueError:
                raise CodecError(
                    f"{argument.name} {arguments[argument.name]} is not a {members.__name__}"
                ) from None
    reader.done()
    refusal = _arguments_refusal(row, set(arguments))
    if refusal is not None:
        raise CodecError(refusal)
    return arguments


def _arguments_refusal(row: Row, given: set[str]) -> str | None:
    missing = [
        argument.name
        for argument in row.arguments
        if argument.required and argument.name not in given
    ]
    if missing:
        return f"{row.call.name.lower()}: missing argument: {', '.join(missing)}"
    elif row.forms and not any(set(form) <= given for form in row.forms):
        return f"{row.call.name.lower()}: the arguments name none of its forms"
    else:
        return None


def _write_argument(writer: Writer, row: Row, argument: Argument, value: object) -> None:
    where = f"{row.call.name.lower()}.{argument.name}"
    if argument.type in (ArgType.INTEGER, ArgType.EPOCH, ArgType.EPOCH_NS):
        if not _is_integer(value):
            raise ValueError(f"{where}: {value!r} is not an integer")
        writer.i64(value)
    elif argument.type is ArgType.STRING:
        if not isinstance(value, str):
            raise ValueError(f"{where}: {value!r} is not a string")
        writer.string(value)
    elif argument.type is ArgType.DOUBLE:
        if not isinstance(value, float):
            raise ValueError(f"{where}: {value!r} is not a float")
        writer.f64(value)
    elif argument.type is ArgType.TICKETS:
        if not all(_is_integer(item) and 0 <= item <= _U64_MAX for item in value):
            raise ValueError(f"{where}: {value!r} are not uint64 tickets")
        writer.u32(len(value))
        for item in value:
            writer.pack(_U64, item)
    else:
        if not all(_is_integer(item) and 0 <= item <= _U32_MAX for item in value):
            raise ValueError(f"{where}: {value!r} are not uint32 request ids")
        writer.u32(len(value))
        for item in value:
            writer.u32(item)


def _read_argument(reader: Reader, argument: Argument) -> object:
    if argument.type in (ArgType.INTEGER, ArgType.EPOCH, ArgType.EPOCH_NS):
        return reader.i64(argument.name)
    elif argument.type is ArgType.STRING:
        return reader.string(argument.name)
    elif argument.type is ArgType.DOUBLE:
        return reader.f64(argument.name)
    elif argument.type is ArgType.TICKETS:
        return tuple(
            reader.unpack(_U64, argument.name)[0] for _ in range(reader.u32(argument.name))
        )
    else:
        return tuple(reader.u32(argument.name) for _ in range(reader.u32(argument.name)))


# ── Results ───────────────────────────────────────────────────────────────────


def read_ea_result(row: Row, answer: binary.Answer) -> object:
    """The results of an EA's answer part, on the broker's clock; raises CodecError for a part out
    of the row's layout, a part before the last of a result that is one record among them."""
    if not answer.last and row.shape not in _ROWS:
        raise CodecError(f"{row.call.name.lower()}: a {row.shape} answer in a part before its last")
    reader = Reader(answer.result)
    if row.shape in (Shape.TICKS, Shape.RATES):
        sampled_at = reader.i64("sampled_at")
        history = _read_value(row, reader, answer.count, binary.Sender.EA)
        value = NativeHistoryRows(
            history.rows, history.served_through, history.generated_minutes, sampled_at=sampled_at
        )
    else:
        value = _read_value(row, reader, answer.count, binary.Sender.EA)
    reader.done()
    return value


def read_hub_result(row: Row, answer: binary.Answer) -> object:
    """The results of a hub's answer part, in true UTC; raises CodecError for a part out of the
    row's layout."""
    reader = Reader(answer.result)
    value = _read_value(row, reader, answer.count, binary.Sender.HUB)
    reader.done()
    return value


def write_result(row: Row, value: object) -> tuple[int, bytes]:
    """The count and the bytes of a result as the hub sends it to a consumer."""
    writer = Writer()
    if row.shape is Shape.STRUCT:
        count = 1
        binary.write_record(writer, row.layout, value)
    elif row.shape is Shape.STRUCTS:
        count = len(value)
        for record in value:
            binary.write_record(writer, row.layout, record)
    elif row.shape is Shape.TICK:
        count = 1
        binary.write_pod(writer, binary.TICK, mirror.TICKS, value)
    elif row.shape is Shape.TICKS:
        return write_history(value, _TICKS)
    elif row.shape is Shape.RATES:
        return write_history(value, _BARS)
    elif row.shape is Shape.RANGES:
        count = len(value.series)
        writer.i64(value.maxbars)
        writer.i64(value.first_tick)
        for series, entry in value.series.items():
            writer.string(series)
            writer.i64(entry.floor)
            writer.i64(entry.measured_at)
            writer.i64(entry.generation)
    elif row.shape is Shape.SCHEDULE:
        count = 1
        binary.write_schedule(writer, value)
    elif row.shape is Shape.TRANSACTIONS:
        count = len(value)
        for transaction in value:
            binary.write_transaction(writer, transaction)
    elif row.shape is Shape.COMMAND_RESULTS:
        count = len(value)
        for command_result in value:
            binary.write_command_result(writer, command_result)
    elif row.shape is Shape.BRACKETS:
        count = len(value)
        for holding in value:
            binary.write_holding(writer, holding)
    else:
        count = 1
        binary.write_sessions(writer, value)
    return count, writer.payload()


def joined(row: Row, parts: list[object]) -> object:
    """A result from the values of its answer's parts, in order: the rows of every part, or the one
    part of a single-record shape."""
    if row.shape in (Shape.STRUCTS, Shape.TRANSACTIONS, Shape.COMMAND_RESULTS, Shape.BRACKETS):
        return tuple(record for part in parts for record in part)
    elif row.shape is Shape.TICKS or row.shape is Shape.RATES:
        return join_history(parts)
    elif len(parts) == 1:
        return parts[0]
    else:
        raise CodecError(f"{row.call.name.lower()}: a {row.shape} answer in {len(parts)} parts")


def typed(row: Row, value: object) -> object:
    """A result as a session hands it back: a struct as its record type, rows as numpy arrays,
    transactions as the frames a live one arrives as."""
    if isinstance(value, HistoryRows):
        return value.rows
    elif row.shape is Shape.STRUCT:
        return STRUCT_TYPES[row.layout.name](**value)
    elif row.shape is Shape.STRUCTS:
        return tuple(STRUCT_TYPES[row.layout.name](**record) for record in value)
    elif row.shape is Shape.TICK:
        return Tick(**value)
    elif row.shape is Shape.BRACKETS:
        return tuple(
            BracketPosition(
                **holding["position"],
                entries=tuple(_bracket_entry(entry) for entry in holding["entries"]),
            )
            for holding in value
        )
    else:
        return value


def _bracket_entry(entry: dict[str, object]) -> BracketEntry:
    """An entry with its slot and kind as their members; raises CodecError for a value neither
    names."""
    try:
        return BracketEntry(
            **(entry | {"slot": CommandSlot(entry["slot"]), "kind": BracketKind(entry["kind"])})
        )
    except ValueError as unknown:
        raise CodecError(f"bracket entry {entry['request_id']}: {unknown}") from None


def _read_value(row: Row, reader: Reader, count: int, sender: binary.Sender) -> object:
    if row.shape is Shape.STRUCT:
        _one(row, count)
        return binary.read_record(reader, row.layout)
    elif row.shape is Shape.STRUCTS:
        return [binary.read_record(reader, row.layout) for _ in range(count)]
    elif row.shape is Shape.TICK:
        _one(row, count)
        return binary.read_pod(reader, binary.TICK, mirror.TICKS)
    elif row.shape is Shape.TICKS:
        return read_history(reader, count, _TICKS)
    elif row.shape is Shape.RATES and sender is binary.Sender.EA:
        return read_history(reader, count, _RATES)
    elif row.shape is Shape.RATES:
        return read_history(reader, count, _BARS)
    elif row.shape is Shape.RANGES and sender is binary.Sender.EA:
        return _measured_floors(reader, count)
    elif row.shape is Shape.RANGES:
        maxbars = reader.i64("maxbars")
        first_tick = reader.i64("first_tick")
        series = {}
        for _ in range(count):
            name = reader.member(Series, "series")
            series[name] = SeriesRange(
                reader.i64("floor"), reader.i64("measured_at"), reader.i64("generation")
            )
        return Ranges(maxbars, series, first_tick)
    elif row.shape is Shape.SCHEDULE:
        _one(row, count)
        return binary.read_schedule(reader)
    elif row.shape is Shape.TRANSACTIONS:
        return [binary.read_transaction(reader) for _ in range(count)]
    elif row.shape is Shape.COMMAND_RESULTS:
        return [binary.read_command_result(reader) for _ in range(count)]
    elif row.shape is Shape.BRACKETS:
        return [binary.read_holding(reader) for _ in range(count)]
    else:
        _one(row, count)
        return binary.read_sessions(reader)


def _measured_floors(reader: Reader, count: int) -> MeasuredFloors:
    """An EA's MaxBars, first real tick and each floor by the timeframe of its series."""
    maxbars = reader.i64("maxbars")
    first_tick = reader.i64("first_tick")
    floors: dict[Series, int] = {}
    for _ in range(count):
        at = reader.offset
        timeframe = reader.i32("timeframe")
        if timeframe == TICK_TIMEFRAME:
            series = Series.TICKS
        else:
            try:
                series = bar_series(timeframe)
            except ValueError as unserved:
                raise CodecError(f"result offset {at}: {unserved}") from None
        if series in floors:
            raise CodecError(f"result offset {at}: timeframe {timeframe} is repeated")
        floors[series] = reader.i64("floor")
    return MeasuredFloors(maxbars, floors, first_tick)


def _one(row: Row, count: int) -> None:
    if count != 1:
        raise CodecError(f"{row.call.name.lower()}: {count} records where a {row.shape} is one")


def _is_integer(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)
