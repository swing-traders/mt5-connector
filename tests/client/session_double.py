"""Doubles of a client's hub session, handing each frame a test delivers to its owner, and the
frames the hub pushes."""

import asyncio
from dataclasses import dataclass

from mt5connector.client.connection import ConnectionState, MT5Connection
from mt5connector.client.hub import Answered, HubSession
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import CommandKind, CommandSide, TransactionType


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
        if row.wait is calls.Wait.COMMAND:
            result = tuple(
                self._row(request) for request in ea_requests(call, arguments, self.tickets)
            )
        else:
            result = getattr(self.venue, call.name.lower())(**arguments)
        await asyncio.sleep(0)
        return Answered(result, 0)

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
