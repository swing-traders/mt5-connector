"""Doubles of a client's hub session, handing each frame a test delivers to its owner, and the
frames the hub pushes."""

import asyncio
from dataclasses import dataclass

from mt5connector.client.connection import ConnectionState, MT5Connection
from mt5connector.client.hub import Answered, HubSession
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import (
    BracketKind,
    CommandKind,
    CommandSide,
    CommandSlot,
    TransactionType,
)

# The execution EA keeps nothing of a bracket request longer than this.
BRACKET_KEEP_MS = 5000
# Half a point of the five-digit pairs the doubles quote.
_HALF_POINT = 0.000005


class SessionDouble:
    """Stands in for HubSession, taking its constructor's arguments."""

    def __init__(self, config, loop, on_frame, on_reconnect, log):
        self.on_frame = on_frame
        self.on_reconnect = on_reconnect
        self.log = log
        self.wanted = []
        self.connected = False
        self.outstanding_asked = 0

    async def connect(self):
        self.connected = True

    async def disconnect(self):
        if not self.connected:
            raise RuntimeError("hub session: not connected")
        self.connected = False

    async def subscribe(self, subscription):
        if subscription not in self.wanted:
            self.wanted.append(subscription)

    async def unsubscribe(self, subscription):
        if subscription in self.wanted:
            self.wanted.remove(subscription)

    async def ask_outstanding(self):
        self.outstanding_asked += 1

    def deliver(self, frame):
        """Hands the frame to the owner as the session does, logging one the owner fails on."""
        try:
            self.on_frame(frame)
        except Exception as exc:
            self.log.exception(f"hub session: a {type(frame).__name__} frame failed", exc)

    def reconnect(self):
        self.on_reconnect()


class ExecSession(SessionDouble):
    """Stands in for the execution client's HubSession, answering from the venue double it is built
    over, and recording every request the client asks."""

    deferring = HubSession.deferring

    def __init__(self, venue, config, loop, on_frame, on_reconnect, log):
        super().__init__(config, loop, on_frame, on_reconnect, log)
        self._log = log
        self.venue = venue
        self.requests: list[tuple[calls.Call, dict]] = []
        self.sent: dict[int, dict] = {}
        # The ticket the terminal holds each position under, by identifier, where it is not the
        # identifier itself.
        self.tickets: dict[int, int] = {}
        self._next_request_id = 1
        # The execution EA's tick clock, in milliseconds, which only a test moves.
        self.now_ms = 0
        # The EA's bracket requests whose effect the position does not show yet, in send order, and
        # the record of each bracket request by request id until its verdict.
        self.brackets: list[dict] = []
        self.records: dict[int, dict] = {}
        # The bracket intent the terminal is sending, whose verdict the EA records even before the
        # send returns; and the request ids whose verdict the EA already published.
        self._sending: dict | None = None
        self._published: set[int] = set()
        self._refused: set[int] = set()
        # The levels the venue applied to each position, by identifier, from the bracket requests it
        # completed, and the venue double's answer they were applied over: a test stating the
        # position anew states its levels too.
        self.applied: dict[int, tuple[float, float]] = {}
        self._applied_over: tuple | None = None
        # The order the EA sent each bracket request in, and the latest one applied per position:
        # MT5 applies one terminal's requests for a position in the order they were sent.
        self._sent_order: dict[int, int] = {}
        self._applied_order: dict[int, int] = {}

    async def connect(self):
        if self.connected:
            raise RuntimeError("hub session: already connected")
        self.connected = True

    def commands(self) -> list[tuple[calls.Call, dict]]:
        """The order intents the client sent, with their arguments, in order."""
        return [
            (call, arguments)
            for call, arguments in self.requests
            if calls.CALLS[call].wait is calls.Wait.COMMAND
        ]

    async def request(self, call: calls.Call, **arguments) -> Answered:
        """A call's answer on a later turn of the loop, once the registry's codec takes its
        arguments: a read's from the venue's method named after it, an order intent's a row per
        venue action the execution EA would send, each the venue's `order_send` answer to the
        request the EA builds. A row answered sent takes the next request id when its result names
        none, and its request is kept whole under it."""
        if not self.connected:
            raise RuntimeError("hub session: not connected")
        row = calls.CALLS[call]
        calls.encode_arguments(row, arguments)
        self.requests.append((call, arguments))
        if call is calls.Call.BRACKET:
            (request,) = ea_requests(call, arguments, self.tickets)
            result = (self._bracket_row(request, arguments),)
        elif row.wait is calls.Wait.COMMAND:
            result = tuple(
                self._row(request) for request in ea_requests(call, arguments, self.tickets)
            )
        elif call is calls.Call.BRACKETS:
            result = self._brackets(arguments["symbol"])
        elif call is calls.Call.POSITIONS_GET:
            result = self._positions(**arguments)
        else:
            result = getattr(self.venue, call.name.lower())(**arguments)
        await asyncio.sleep(0)
        return Answered(result, 0)

    def deliver(self, frame):
        """Hands the frame over as the execution EA publishes it: a bracket's verdict with the EA's
        record of its request, which leaves the EA with it, a refusal taking the request out of the
        comparison too."""
        if (
            isinstance(frame, binary.TradeTransaction)
            and frame.transaction["type"] == TransactionType.REQUEST
            and frame.request["action"] == mirror.TRADE_ACTION_SLTP
        ):
            if frame.result["retcode"] in (
                mirror.TRADE_RETCODE_DONE,
                mirror.TRADE_RETCODE_NO_CHANGES,
            ):
                self._apply(frame.request, frame.result["request_id"])
            if frame.record["position"] == 0:
                frame = self._recorded(frame)
        super().deliver(frame)

    def _apply(self, request: dict, request_id: int) -> None:
        """The venue completing a bracket request: its position holds both levels it set, unless a
        request sent after it has been applied already."""
        identifiers = {ticket: identifier for identifier, ticket in self.tickets.items()}
        if self._applied_over != self._statement():
            self.applied.clear()
            self._applied_order.clear()
            self._applied_over = self._statement()
        identifier = identifiers.get(request["position"], request["position"])
        sent = self._sent_order.get(request_id, len(self._sent_order) + 1)
        if sent > self._applied_order.get(identifier, 0):
            self._applied_order[identifier] = sent
            self.applied[identifier] = (request["sl"], request["tp"])

    def _statement(self) -> tuple:
        return (
            id(self.venue.positions_get.side_effect),
            id(self.venue.positions_get.return_value),
        )

    def _positions(self, **arguments) -> tuple:
        """The venue double's positions, each holding the levels the venue applied since the
        double's answer was stated."""
        positions = self.venue.positions_get(**arguments)
        if self._applied_over != self._statement():
            return tuple(positions)
        held = []
        for position in positions:
            if position.identifier in self.applied:
                sl, tp = self.applied[position.identifier]
                held.append(position._replace(sl=sl, tp=tp))
            else:
                held.append(position)
        return tuple(held)

    def _recorded(self, frame: binary.TradeTransaction) -> binary.TradeTransaction:
        request_id = frame.result["request_id"]
        self._prune()
        record = self.records.pop(request_id, None)
        if record is None and self._sending is not None and request_id not in self._published:
            record = _record(self._sending)
        if record is not None:
            self._published.add(request_id)
            frame = binary.TradeTransaction(
                frame.transaction, frame.request, frame.result, record["record"]
            )
        if frame.result["retcode"] not in (
            mirror.TRADE_RETCODE_DONE,
            mirror.TRADE_RETCODE_NO_CHANGES,
        ):
            self.brackets = [entry for entry in self.brackets if entry["request_id"] != request_id]
            self._refused.add(request_id)
        return frame

    def ea_restart(self):
        """The execution EA starting again: everything it kept of its bracket requests is gone."""
        self.brackets.clear()
        self.records.clear()

    def _prune(self):
        self.brackets = [
            entry for entry in self.brackets if self.now_ms - entry["sent_at"] <= BRACKET_KEEP_MS
        ]
        self.records = {
            request_id: record
            for request_id, record in self.records.items()
            if self.now_ms - record["sent_at"] <= BRACKET_KEEP_MS
        }

    def _position(self, symbol: str, identifier: int):
        for position in self._positions(symbol=symbol):
            if position.identifier == identifier:
                return position
        return None

    def _read_back(self, position) -> None:
        """Drops the position's newest request whose pair it holds, and every one of the position's
        sent before it."""
        newest = None
        for index, entry in enumerate(self.brackets):
            if entry["identifier"] == position.identifier and _same(
                entry, position.sl, position.tp
            ):
                newest = index
        if newest is not None:
            self.brackets = [
                entry
                for index, entry in enumerate(self.brackets)
                if index > newest or entry["identifier"] != position.identifier
            ]

    def _bracket_row(self, request: dict, arguments: dict) -> binary.CommandResult:
        """The execution EA's row for a bracket intent: stated 10004 unsent when the pair it expects
        is not the position's overlaid by the EA's requests it does not show yet, else the venue's
        answer, a request sent kept in both of the EA's records."""
        position = self._position(arguments["symbol"], arguments["position"])
        sent_pair = None
        if position is not None:
            self._prune()
            self._read_back(position)
            sent_pair = (position.sl, position.tp)
            for entry in self.brackets:
                if entry["identifier"] == arguments["position"]:
                    sent_pair = (entry["sl"], entry["tp"])
        if sent_pair is not None and not _same(
            {"sl": arguments["expected_sl"], "tp": arguments["expected_tp"]}, *sent_pair
        ):
            result = zeroed(binary.TRADE_RESULT) | {
                "retcode": mirror.TRADE_RETCODE_REQUOTE,
                "comment": "Requote",
            }
            return binary.CommandResult(request, result, 0)
        self._sending = arguments
        try:
            answered = self._row(request)
        finally:
            self._sending = None
        request_id = answered.result["request_id"]
        if answered.result["retcode"] == mirror.TRADE_RETCODE_PLACED:
            self._sent_order[request_id] = len(self._sent_order) + 1
            if request_id not in self._refused:
                self.brackets.append(
                    {
                        "identifier": arguments["position"],
                        "request_id": request_id,
                        "slot": int(arguments["slot"]),
                        "generation": arguments["generation"],
                        "kind": int(arguments["kind"]),
                        "volume": arguments["volume"],
                        "sl": arguments["sl"],
                        "tp": arguments["tp"],
                        "sent_at": self.now_ms,
                    }
                )
            if request_id not in self._published:
                self.records[request_id] = _record(arguments) | {"sent_at": self.now_ms}
        return answered

    def _brackets(self, symbol: str) -> tuple:
        """The brackets read: every open position of the symbol with the EA's requests for it the
        position does not show yet."""
        self._prune()
        holdings = []
        for position in self._positions(symbol=symbol):
            self._read_back(position)
            entries = tuple(
                calls.BracketEntry(
                    request_id=entry["request_id"],
                    slot=CommandSlot(entry["slot"]),
                    generation=entry["generation"],
                    kind=BracketKind(entry["kind"]),
                    volume=entry["volume"],
                    sl=entry["sl"],
                    tp=entry["tp"],
                    age_ms=self.now_ms - entry["sent_at"],
                )
                for entry in self.brackets
                if entry["identifier"] == position.identifier
            )
            holdings.append(
                calls.BracketPosition(
                    **{name: getattr(position, name) for name in binary.BRACKET_POSITION.fields},
                    entries=entries,
                )
            )
        return tuple(holdings)

    def _row(self, request: dict) -> binary.CommandResult:
        answered = self.venue.order_send(request)
        if isinstance(answered, Unsent):
            return binary.CommandResult(request, answered.result._asdict(), answered.error)
        else:
            if answered.retcode == mirror.TRADE_RETCODE_PLACED:
                if answered.request_id == 0:
                    answered = answered._replace(request_id=self._next_request_id)
                    self._next_request_id += 1
                self.sent[answered.request_id] = request
            return binary.CommandResult(request, answered._asdict(), 0)


def _same(entry: dict, sl: float, tp: float) -> bool:
    return abs(entry["sl"] - sl) < _HALF_POINT and abs(entry["tp"] - tp) < _HALF_POINT


def _record(arguments: dict) -> dict:
    """The record the execution EA keeps of a bracket intent it sent, as its verdict carries it."""
    return {
        "record": {
            "position": arguments["position"],
            "slot": int(arguments["slot"]),
            "generation": arguments["generation"],
            "kind": int(arguments["kind"]),
            "volume": arguments["volume"],
        }
    }


@dataclass(frozen=True)
class Unsent:
    """A venue action the terminal did not send: MT5's result, and the runtime error it left."""

    result: tuple
    error: int


def ea_requests(call: calls.Call, arguments: dict, tickets: dict[int, int]) -> list[dict]:
    """The MqlTradeRequests the execution EA builds for an order intent, every member it leaves
    unset zero: one per ticket of a cancel, one for any other intent."""
    base = zeroed(binary.TRADE_REQUEST) | {
        "symbol": arguments["symbol"],
        "magic": arguments["magic"],
    }
    if call is calls.Call.CANCEL:
        return [
            base | {"action": mirror.TRADE_ACTION_REMOVE, "order": ticket}
            for ticket in arguments["tickets"]
        ]
    elif call is calls.Call.BRACKET:
        position = tickets.get(arguments["position"], arguments["position"])
        return [
            base
            | {
                "action": mirror.TRADE_ACTION_SLTP,
                "position": position,
                "sl": arguments["sl"],
                "tp": arguments["tp"],
            }
        ]
    elif call is calls.Call.CLOSE:
        position = tickets.get(arguments["position"], arguments["position"])
        return [
            base
            | _deal(arguments["side"])
            | {
                "comment": arguments["comment"],
                "volume": arguments["volume"],
                "deviation": arguments["deviation"],
                "position": position,
            }
        ]
    elif call is calls.Call.MODIFY:
        return [
            base
            | {"action": mirror.TRADE_ACTION_MODIFY, "order": arguments["ticket"]}
            | _prices(arguments)
        ]
    elif arguments["kind"] == CommandKind.MARKET:
        return [
            base
            | _deal(arguments["side"])
            | {
                "comment": arguments["comment"],
                "volume": arguments["volume"],
                "deviation": arguments["deviation"],
            }
        ]
    else:
        return [
            base
            | {
                "action": mirror.TRADE_ACTION_PENDING,
                "comment": arguments["comment"],
                "volume": arguments["volume"],
                "type_filling": mirror.ORDER_FILLING_RETURN,
            }
            | _prices(arguments)
        ]


def _deal(side: CommandSide) -> dict:
    if side == CommandSide.BUY:
        return {"action": mirror.TRADE_ACTION_DEAL, "type": mirror.ORDER_TYPE_BUY}
    else:
        return {"action": mirror.TRADE_ACTION_DEAL, "type": mirror.ORDER_TYPE_SELL}


def _prices(arguments: dict) -> dict:
    """A pending request's prices and lifetime as the EA lays them out from the intent's kind."""
    if arguments["kind"] == CommandKind.STOP:
        prices = {"price": arguments["trigger"]}
    elif arguments["kind"] == CommandKind.STOP_LIMIT:
        prices = {"price": arguments["trigger"], "stoplimit": arguments["price"]}
    else:
        prices = {"price": arguments["price"]}
    if arguments["expiry"] == 0:
        return prices | {"type_time": mirror.ORDER_TIME_GTC}
    else:
        return prices | {
            "type_time": mirror.ORDER_TIME_SPECIFIED,
            "expiration": arguments["expiry"],
        }


def connected_over(session: SessionDouble, config, *, account=None) -> MT5Connection:
    """A real connection, connected over a session double as its one hub session: the double hands
    every frame and reconnect to the connection, which hands them on to the client each concerns."""
    connection = MT5Connection(config)
    session.on_frame = connection._on_frame
    session.on_reconnect = connection._on_reconnect
    session.connected = True
    connection._session = session
    connection._login_account = account
    connection._state = ConnectionState.CONNECTED
    return connection


def zeroed(layout: binary.Layout) -> dict[str, object]:
    """A record of the layout with every member zero, as MQL5 initialises a struct."""
    record = {}
    for member in layout.members:
        if member.declared is mirror.MqlType.STRING:
            record[member.name] = ""
        elif member.declared is mirror.MqlType.DOUBLE:
            record[member.name] = 0.0
        else:
            record[member.name] = 0
    return record


def transaction_frame(kind: TransactionType, request=None, result=None, **transaction):
    """A trade transaction of `kind` with its other members zero, and the request and result the EA
    passes with it, zero unless given."""
    return binary.TradeTransaction(
        zeroed(binary.TRADE_TRANSACTION) | {"type": int(kind)} | transaction,
        zeroed(binary.TRADE_REQUEST) | (request or {}),
        zeroed(binary.TRADE_RESULT) | (result or {}),
        zeroed(binary.BRACKET_RECORD),
    )


def deal_added(deal):
    """The DEAL_ADD the venue pushes for a deal it added to its history."""
    return transaction_frame(
        TransactionType.DEAL_ADD,
        deal=deal.ticket,
        order=deal.order,
        position=deal.position_id,
        symbol=deal.symbol,
        price=deal.price,
        volume=deal.volume,
    )


def order_left(kind: TransactionType, order):
    """The ORDER_DELETE or HISTORY_ADD the venue pushes for an order it ended."""
    return transaction_frame(kind, order=order.ticket, symbol=order.symbol, order_state=order.state)


def verdict_of(request: dict, request_id: int, retcode: int, **result):
    """The REQUEST the venue pushes with its verdict on the trade request sent under
    `request_id`."""
    return transaction_frame(
        TransactionType.REQUEST,
        request=request,
        result={"retcode": retcode, "request_id": request_id} | result,
    )


def request_done(ticket: int, comment: str, magic: int, action=mirror.TRADE_ACTION_DEAL, **result):
    """The REQUEST the venue pushes after completing a trade request that placed `ticket`, which no
    command of the client's awaits."""
    return transaction_frame(
        TransactionType.REQUEST,
        request={"action": action, "magic": magic, "comment": comment, "symbol": "EURUSD"},
        result={"retcode": mirror.TRADE_RETCODE_DONE, "order": ticket} | result,
    )
