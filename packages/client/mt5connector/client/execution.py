"""The NT execution client for an MT5 hedging account: one trader's orders and position exits at the
venue, the order events the venue confirms, and the reports NT's reconciliation reads.

State, none of which survives a restart on its own — connect rebuilds it from NT's cache and the
venue:

- the ticket index, venue order ticket ↔ client order id: rebuilt at connect from every ticket NT's
  orders hold or held as their venue order id, extended by each accepted submit, each comment the
  digest lane matches and each execution an exit takes the ticket of;
- the deals already seen;
- the tickets of the orders whose end the client emitted;
- the tickets no NT order explains, logged once each;
- the commands in flight: those whose immediate answer is outstanding, in the order they started,
  and those the terminal sent, by request id, until their verdict — kept across a disconnect, since
  the session settles them at its next connect;
- the start sequence of each command and the last proven level per position and bracket slot,
  cleared on disconnect; a lost outcome forgets that slot's proof;
- the verdicts of this trader's requests no command awaited when they came, held only for an
  unanswered command naming their order comment, order ticket or bracket position;
- the handling of each pushed transaction still reading the venue, and the orders whose accept is
  in flight, so a verdict the terminal delivers again starts no second one;
- whether an account report is owed, when the next one is due, and whether the last one went
  unanswered.

An exit order keeps no state here: its synthetic venue order id,
`{identifier}-{SL|TP}-{generation}`, names the bracket it occupies, its generation its place among
every exit NT holds of that bracket, and it takes the ticket of each order the venue executes that
bracket with."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import IntFlag, StrEnum
from hashlib import sha256
from operator import attrgetter
from typing import TYPE_CHECKING

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import (
    BatchCancelOrders,
    CancelAllOrders,
    CancelOrder,
    GenerateFillReports,
    GenerateOrderStatusReport,
    GenerateOrderStatusReports,
    GeneratePositionStatusReports,
    ModifyOrder,
    QueryAccount,
    SubmitOrder,
    SubmitOrderList,
)
from nautilus_trader.execution.reports import (
    FillReport,
    OrderStatusReport,
    PositionStatusReport,
)
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.enums import (
    AccountType,
    ContingencyType,
    LiquiditySide,
    OmsType,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionSide,
    TimeInForce,
    TriggerType,
    order_type_to_str,
    time_in_force_to_str,
)
from nautilus_trader.model.identifiers import (
    AccountId,
    ClientId,
    ClientOrderId,
    InstrumentId,
    PositionId,
    TradeId,
    TraderId,
    Venue,
    VenueOrderId,
)
from nautilus_trader.model.objects import AccountBalance, MarginBalance, Money, Price, Quantity

from mt5connector.client.concurrency import _fan_out
from mt5connector.client.connection import AccountSnapshot, MarginMode
from mt5connector.client.currencies import register_venue_currency, venue_currency
from mt5connector.client.errors import (
    EaError,
    EaGone,
    HubTimeout,
    MT5ConfigError,
    MT5ConnectionError,
    MT5InstrumentError,
    MT5OrderError,
    NoPublisher,
    NotReady,
    NotSent,
    NotServed,
    Overflow,
    ProtocolError,
    ResponseLost,
    Syncing,
)
from mt5connector.client.events import DealsRecovery, deal_figures, deals_topic, recovery_topic
from mt5connector.client.hub import SESSION_MARGIN_S
from mt5connector.client.parsing import InstrumentAny, finite_decimal
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import Stream, Subscription, TransactionType

if TYPE_CHECKING:
    from nautilus_trader.config import InstrumentProviderConfig
    from nautilus_trader.model.orders import Order

    from mt5connector.client.config import MT5Config
    from mt5connector.client.connection import MT5Connection
    from mt5connector.client.providers import MT5InstrumentProvider


def magic_for(trader_id: TraderId) -> int:
    """The magic marking the orders of the trader `trader_id`: the first 8 bytes of its SHA-256,
    masked to 63 bits so the venue's ulong and long readings of it agree."""
    digest = sha256(trader_id.value.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") & 0x7FFF_FFFF_FFFF_FFFF


def _account_id_of(venue: Venue, login: int, magic: int) -> AccountId:
    """The account id a trader books under: the venue, the first 8 hex digits of the SHA-256 of the
    login's decimal string, so the login reaches no log, and the trader's magic, so the traders of
    one login book apart."""
    login_hash = sha256(str(login).encode("utf-8")).hexdigest()[:8]
    return AccountId(f"{venue}-{login_hash}-{magic}")


# The venue refuses a comment of 30 characters or more.
_COMMENT_LENGTH = 29


def order_comment(client_order_id: ClientOrderId) -> str:
    """The comment an order carries to the venue: its client order id's SHA-256 in hex, cut to the
    length the venue accepts."""
    return sha256(client_order_id.value.encode("utf-8")).hexdigest()[:_COMMENT_LENGTH]


class SymbolFilling(IntFlag):
    """The fillings a symbol allows besides RETURN, which every symbol allows and no flag marks:
    `symbol_info().filling_mode`."""

    FOK = 1
    IOC = 2
    BOC = 4


class OrderState(StrEnum):
    """An order's state at the venue: `TradeOrder.state`."""

    STARTED = "STARTED"
    PLACED = "PLACED"
    CANCELED = "CANCELED"
    PARTIAL = "PARTIAL"
    FILLED = "FILLED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    REQUEST_ADD = "REQUEST_ADD"
    REQUEST_MODIFY = "REQUEST_MODIFY"
    REQUEST_CANCEL = "REQUEST_CANCEL"


class DealType(StrEnum):
    """What a deal is: `TradeDeal.type`."""

    BUY = "BUY"
    SELL = "SELL"
    BALANCE = "BALANCE"
    CREDIT = "CREDIT"
    CHARGE = "CHARGE"
    CORRECTION = "CORRECTION"
    BONUS = "BONUS"
    COMMISSION = "COMMISSION"
    COMMISSION_DAILY = "COMMISSION_DAILY"
    COMMISSION_MONTHLY = "COMMISSION_MONTHLY"
    COMMISSION_AGENT_DAILY = "COMMISSION_AGENT_DAILY"
    COMMISSION_AGENT_MONTHLY = "COMMISSION_AGENT_MONTHLY"
    INTEREST = "INTEREST"
    BUY_CANCELED = "BUY_CANCELED"
    SELL_CANCELED = "SELL_CANCELED"
    DIVIDEND = "DIVIDEND"
    DIVIDEND_FRANKED = "DIVIDEND_FRANKED"
    TAX = "TAX"


class DealEntry(StrEnum):
    """How a deal stands to its position: `TradeDeal.entry`."""

    IN = "IN"
    OUT = "OUT"
    INOUT = "INOUT"
    OUT_BY = "OUT_BY"


class Reason(StrEnum):
    """What made a deal: `TradeDeal.reason`."""

    CLIENT = "CLIENT"
    MOBILE = "MOBILE"
    WEB = "WEB"
    EXPERT = "EXPERT"
    SL = "SL"
    TP = "TP"
    SO = "SO"
    ROLLOVER = "ROLLOVER"
    VMARGIN = "VMARGIN"
    SPLIT = "SPLIT"


class Slot(StrEnum):
    """A position's exit bracket at the venue, which holds one of each."""

    SL = "SL"
    TP = "TP"


@dataclass(frozen=True)
class _ExitId:
    """An exit order's synthetic venue order id: the position it exits, the bracket it occupies, and
    its place among the orders that have occupied that bracket."""

    identifier: int
    slot: Slot
    generation: int

    @property
    def venue_order_id(self) -> VenueOrderId:
        return VenueOrderId(f"{self.identifier}-{self.slot}-{self.generation}")


_EXIT_ID = re.compile(r"(\d+)-(SL|TP)-(\d+)")


class Command(StrEnum):
    """What a trade request the client sends does."""

    # An entry, or a close of a position.
    PLACE = "place"
    # An exit taking its position's bracket.
    BRACKET = "bracket"
    AMEND = "amend"
    CLEAR = "clear"
    # A resting order's prices moved.
    MODIFY = "modify"
    REMOVE = "remove"


class SendOutcome(StrEnum):
    """What the terminal's answer to a trade request, or the venue's verdict on it, proves."""

    SENT = "SENT"
    DONE = "DONE"
    REFUSED = "REFUSED"
    # No answer proves either way; the venue may have acted on the request.
    LOST = "LOST"
    NOT_SENT = "NOT_SENT"


@dataclass(frozen=True)
class _Sent:
    """What the terminal's answer to a trade request proves."""

    outcome: SendOutcome
    reason: str
    result: tuple | None = None


@dataclass(eq=False)
class _Pending:
    """A command in flight, from its start to its verdict."""

    command: Command
    order: Order
    sequence: int
    slot: Slot | None = None
    identifier: int | None = None
    level: Price | None = None
    quantity: Quantity | None = None
    ticket: int | None = None
    price: Price | None = None
    trigger: Price | None = None
    position_ticket: int | None = None


@dataclass(frozen=True)
class _Held:
    """A verdict of this trader's that no command awaited when it came."""

    request: dict
    result: dict
    taken: float


_ORDER_STATES = {
    mirror.ORDER_STATE_STARTED: OrderState.STARTED,
    mirror.ORDER_STATE_PLACED: OrderState.PLACED,
    mirror.ORDER_STATE_CANCELED: OrderState.CANCELED,
    mirror.ORDER_STATE_PARTIAL: OrderState.PARTIAL,
    mirror.ORDER_STATE_FILLED: OrderState.FILLED,
    mirror.ORDER_STATE_REJECTED: OrderState.REJECTED,
    mirror.ORDER_STATE_EXPIRED: OrderState.EXPIRED,
    mirror.ORDER_STATE_REQUEST_ADD: OrderState.REQUEST_ADD,
    mirror.ORDER_STATE_REQUEST_MODIFY: OrderState.REQUEST_MODIFY,
    mirror.ORDER_STATE_REQUEST_CANCEL: OrderState.REQUEST_CANCEL,
}
_STATUSES = {
    OrderState.STARTED: OrderStatus.ACCEPTED,
    OrderState.PLACED: OrderStatus.ACCEPTED,
    OrderState.CANCELED: OrderStatus.CANCELED,
    OrderState.PARTIAL: OrderStatus.PARTIALLY_FILLED,
    OrderState.FILLED: OrderStatus.FILLED,
    OrderState.REJECTED: OrderStatus.REJECTED,
    OrderState.EXPIRED: OrderStatus.EXPIRED,
    OrderState.REQUEST_ADD: OrderStatus.ACCEPTED,
    OrderState.REQUEST_MODIFY: OrderStatus.ACCEPTED,
    OrderState.REQUEST_CANCEL: OrderStatus.ACCEPTED,
}
# How a pending order ends other than filled; a fill's end is its deal's.
_ENDS = frozenset({OrderState.CANCELED, OrderState.EXPIRED, OrderState.REJECTED})

_VENUE_ORDER_TYPES = {
    mirror.ORDER_TYPE_BUY: (OrderSide.BUY, OrderType.MARKET),
    mirror.ORDER_TYPE_SELL: (OrderSide.SELL, OrderType.MARKET),
    mirror.ORDER_TYPE_BUY_LIMIT: (OrderSide.BUY, OrderType.LIMIT),
    mirror.ORDER_TYPE_SELL_LIMIT: (OrderSide.SELL, OrderType.LIMIT),
    mirror.ORDER_TYPE_BUY_STOP: (OrderSide.BUY, OrderType.STOP_MARKET),
    mirror.ORDER_TYPE_SELL_STOP: (OrderSide.SELL, OrderType.STOP_MARKET),
    mirror.ORDER_TYPE_BUY_STOP_LIMIT: (OrderSide.BUY, OrderType.STOP_LIMIT),
    mirror.ORDER_TYPE_SELL_STOP_LIMIT: (OrderSide.SELL, OrderType.STOP_LIMIT),
}
_PENDING_TYPES = {
    (OrderType.LIMIT, OrderSide.BUY): mirror.ORDER_TYPE_BUY_LIMIT,
    (OrderType.LIMIT, OrderSide.SELL): mirror.ORDER_TYPE_SELL_LIMIT,
    (OrderType.STOP_MARKET, OrderSide.BUY): mirror.ORDER_TYPE_BUY_STOP,
    (OrderType.STOP_MARKET, OrderSide.SELL): mirror.ORDER_TYPE_SELL_STOP,
    (OrderType.STOP_LIMIT, OrderSide.BUY): mirror.ORDER_TYPE_BUY_STOP_LIMIT,
    (OrderType.STOP_LIMIT, OrderSide.SELL): mirror.ORDER_TYPE_SELL_STOP_LIMIT,
}
_TIMES_IN_FORCE = {
    mirror.ORDER_TIME_GTC: TimeInForce.GTC,
    mirror.ORDER_TIME_DAY: TimeInForce.DAY,
    mirror.ORDER_TIME_SPECIFIED: TimeInForce.GTD,
    mirror.ORDER_TIME_SPECIFIED_DAY: TimeInForce.GTD,
}
_PENDING_ORDER_TYPES = frozenset({OrderType.LIMIT, OrderType.STOP_MARKET, OrderType.STOP_LIMIT})
_ORDER_TYPES = _PENDING_ORDER_TYPES | {OrderType.MARKET}
_TIMES_IN_FORCE_SENT = frozenset({TimeInForce.GTC, TimeInForce.GTD})

_DONE_RETCODES = frozenset(
    {mirror.TRADE_RETCODE_DONE, mirror.TRADE_RETCODE_PLACED, mirror.TRADE_RETCODE_DONE_PARTIAL}
)
# The venue answers a bracket request that sets what it already holds with "no changes".
_BRACKET_DONE_RETCODES = _DONE_RETCODES | {mirror.TRADE_RETCODE_NO_CHANGES}
_RETCODE_NAMES = {
    value: name for name, value in mirror.CONSTANTS.items() if name.startswith("TRADE_RETCODE_")
}
# The commands that set a position's bracket.
_BRACKET_COMMANDS = frozenset({Command.BRACKET, Command.AMEND, Command.CLEAR})
# The answers to an order_send whose request went out, and those to one that never reached the
# venue.
_LOST_ANSWERS = (ResponseLost, ProtocolError, HubTimeout, EaGone)
_UNSENT_ANSWERS = (EaError, Overflow, NotReady, Syncing, NotSent, NotServed, NoPublisher)
# A verdict no command awaited is held this long at most: an answer that could still claim it would
# have come within the command's deadline and the session's margin.
_UNCLAIMED_S = calls.COMMAND_DEADLINE_S + SESSION_MARGIN_S
# A deals recovery is a read: one answered later is dropped, and its consumer asks again.
_RECOVERY_DEADLINE_S = calls.READ_DEADLINE_S + SESSION_MARGIN_S
# The recovery reads a client has in flight at once: each holds one of its connection's pending
# slots on the hub, which its orders and fill reads share.
_RECOVERIES_IN_FLIGHT = 2
_DEAL_TYPES = {
    mirror.DEAL_TYPE_BUY: DealType.BUY,
    mirror.DEAL_TYPE_SELL: DealType.SELL,
    mirror.DEAL_TYPE_BALANCE: DealType.BALANCE,
    mirror.DEAL_TYPE_CREDIT: DealType.CREDIT,
    mirror.DEAL_TYPE_CHARGE: DealType.CHARGE,
    mirror.DEAL_TYPE_CORRECTION: DealType.CORRECTION,
    mirror.DEAL_TYPE_BONUS: DealType.BONUS,
    mirror.DEAL_TYPE_COMMISSION: DealType.COMMISSION,
    mirror.DEAL_TYPE_COMMISSION_DAILY: DealType.COMMISSION_DAILY,
    mirror.DEAL_TYPE_COMMISSION_MONTHLY: DealType.COMMISSION_MONTHLY,
    mirror.DEAL_TYPE_COMMISSION_AGENT_DAILY: DealType.COMMISSION_AGENT_DAILY,
    mirror.DEAL_TYPE_COMMISSION_AGENT_MONTHLY: DealType.COMMISSION_AGENT_MONTHLY,
    mirror.DEAL_TYPE_INTEREST: DealType.INTEREST,
    mirror.DEAL_TYPE_BUY_CANCELED: DealType.BUY_CANCELED,
    mirror.DEAL_TYPE_SELL_CANCELED: DealType.SELL_CANCELED,
    mirror.DEAL_DIVIDEND: DealType.DIVIDEND,
    mirror.DEAL_DIVIDEND_FRANKED: DealType.DIVIDEND_FRANKED,
    mirror.DEAL_TAX: DealType.TAX,
}
_DEAL_ENTRIES = {
    mirror.DEAL_ENTRY_IN: DealEntry.IN,
    mirror.DEAL_ENTRY_OUT: DealEntry.OUT,
    mirror.DEAL_ENTRY_INOUT: DealEntry.INOUT,
    mirror.DEAL_ENTRY_OUT_BY: DealEntry.OUT_BY,
}
_CLOSING_ENTRIES = frozenset({DealEntry.OUT, DealEntry.OUT_BY})
_DEAL_REASONS = {
    mirror.DEAL_REASON_CLIENT: Reason.CLIENT,
    mirror.DEAL_REASON_MOBILE: Reason.MOBILE,
    mirror.DEAL_REASON_WEB: Reason.WEB,
    mirror.DEAL_REASON_EXPERT: Reason.EXPERT,
    mirror.DEAL_REASON_SL: Reason.SL,
    mirror.DEAL_REASON_TP: Reason.TP,
    mirror.DEAL_REASON_SO: Reason.SO,
    mirror.DEAL_REASON_ROLLOVER: Reason.ROLLOVER,
    mirror.DEAL_REASON_VMARGIN: Reason.VMARGIN,
    mirror.DEAL_REASON_SPLIT: Reason.SPLIT,
}
# A stop-out is the venue closing the position itself, never its stop loss executing.
_BRACKET_SLOTS = {Reason.SL: Slot.SL, Reason.TP: Slot.TP}


class MT5LiveExecutionClient(LiveExecutionClient):
    """Live execution client for an MT5 hedging account, trading for the trader it is built for."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        connection: MT5Connection,
        account: AccountSnapshot,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: MT5InstrumentProvider,
        config: MT5Config,
        loads: InstrumentProviderConfig,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(config.venue.value),
            venue=config.venue,
            oms_type=OmsType.HEDGING,
            account_type=AccountType.MARGIN,
            # The account keeps one balance, in its currency; NT takes it only at construction.
            base_currency=venue_currency(account.currency, account),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
        )
        self._conn = connection
        self._config = config
        self._provider = instrument_provider
        # What the client's config names as its instruments, which its provider loads beside the
        # symbols quoting the pairs their fee conversions need.
        self._loads = loads
        self._magic = magic_for(self.trader_id)
        self._account_task: asyncio.Task | None = None
        # The task NT runs `_connect` as, while it runs, for a disconnect to end.
        self._connecting: asyncio.Task | None = None
        self._client_order_ids: dict[int, ClientOrderId] = {}
        self._tickets: dict[ClientOrderId, int] = {}
        self._seen_deals: set[int] = set()
        self._ended: set[int] = set()
        self._unresolved: set[int] = set()
        self._unanswered: list[_Pending] = []
        self._pending: dict[int, _Pending] = {}
        self._command_sequence = 0
        self._proven: dict[tuple[int, Slot], Price | None] = {}
        self._held: dict[int, _Held] = {}
        self._handlers: set[asyncio.Task] = set()
        self._accepting: set[ClientOrderId] = set()
        self._recovering: set[asyncio.Task] = set()
        self._account_owed = False
        self._account_due_ns = 0
        self._account_unanswered = False

    # ── Connect / disconnect ──────────────────────────────────────────────────

    async def _connect(self) -> None:
        """Connects for this trader over its connection's session, refusing an account that is not
        a tradable hedging session before anything is reported or sent; the trade transactions are
        taken and subscribed only once the venue is taken in, then the outcomes of the commands
        still outstanding are asked, and a failure after taking them stops taking them. Raises
        MT5ConfigError for such an account or a provider config that names nothing to load,
        MT5OrderError naming a deal whose owed fill cannot be built, RuntimeError on a connected
        client."""
        if self._account_task is not None:
            raise RuntimeError("execution client: already connected")
        self._connecting = asyncio.current_task()
        try:
            self._conn.ensure_connected()
            account = await self._conn.account_info()
            terminal = await self._conn.terminal_info()
            if account.margin_mode != MarginMode.RETAIL_HEDGING:
                raise MT5ConfigError(
                    f"the client declares {self.oms_type.name}, the account's margin mode is "
                    f"{account.margin_mode}"
                )
            elif terminal["trade_allowed"] and not account.trade_allowed:
                raise MT5ConfigError(
                    "read-only (investor) session: the account does not allow trading"
                )

            self._set_account_id(_account_id_of(self._config.venue, account.login, self._magic))
            await self._provider.initialize()
            # Money mints at its currency's registered precision, which NT may hold at a guess.
            register_venue_currency(self.base_currency)
            for instrument in self._provider.list_all():
                register_venue_currency(instrument.quote_currency)

            self._index_nt_orders()
            await self._take_in_venue()
            await self._refresh_account()
            self._account_unanswered = False
            # Every transaction the connection held while this client was away arrives here first.
            self._conn.attach_trades(self._on_push_frame)
            try:
                await self._conn.session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
                self._msgbus.subscribe(topic=recovery_topic(self.venue), handler=self._on_recovery)
            except BaseException:
                await self._stop_taking_trades()
                raise
            self._handle(self._conn.session.ask_outstanding())
            self._account_task = self._loop.create_task(
                self._account_loop(),
                name="MT5LiveExecutionClient._account_loop",
            )
            self._log.info(f"connected, the hub session at {self._config.ws_display_url}")
        finally:
            self._connecting = None

    async def _disconnect(self) -> None:
        """Ends a connect still under way, which stops taking the trade transactions it took, or
        stops the account loop and stops taking them; then stops the handling of every pushed
        transaction and drops the client's view of the venue. The shared session stays connected,
        and the commands the terminal sent stay in it, for the verdicts asked at the next connect.
        Raises RuntimeError on a client never connected."""
        if self._connecting is not None:
            self._connecting.cancel()
            try:
                await self._connecting
            except asyncio.CancelledError:
                pass
        elif self._account_task is not None:
            self._account_task.cancel()
            try:
                await self._account_task
            except asyncio.CancelledError:
                pass
            self._account_task = None
            await self._stop_taking_trades()
        else:
            raise RuntimeError("execution client: not connected")
        for task in self._handlers:
            task.cancel()
        self._held.clear()
        self._proven.clear()
        self._client_order_ids.clear()
        self._tickets.clear()
        self._seen_deals.clear()
        self._ended.clear()
        self._unresolved.clear()
        self._log.info("disconnected")

    async def _stop_taking_trades(self) -> None:
        """Unsubscribes the trade transactions and the recovery topic and leaves the connection to
        hold each transaction that arrives until the next connect."""
        if self._msgbus.is_subscribed(topic=recovery_topic(self.venue), handler=self._on_recovery):
            self._msgbus.unsubscribe(topic=recovery_topic(self.venue), handler=self._on_recovery)
        await self._conn.session.unsubscribe(Subscription(Stream.TRADE_TRANSACTIONS))
        self._conn.detach_trades()

    def _index_nt_orders(self) -> None:
        """Rebuilds the ticket index from every ticket NT's orders at this venue hold or held as
        their venue order id, so an exit keeps each execution its bracket took; an order the venue
        never accepted has none and is reconciliation's to resolve."""
        self._client_order_ids.clear()
        self._tickets.clear()
        for order in self._cache.orders(venue=self.venue):
            self._index_nt_order(order)

    def _index_nt_order(self, order: Order) -> None:
        venue_order_ids = [
            venue_order_id
            for venue_order_id in (*order.venue_order_ids, order.venue_order_id)
            if venue_order_id is not None
        ]
        for venue_order_id in venue_order_ids:
            if venue_order_id.value.isdigit():
                self._index(int(venue_order_id.value), order.client_order_id)
            else:
                self._log.debug(f"{venue_order_id!r} is not a venue ticket")

    async def _take_in_venue(self) -> None:
        """Marks every deal in the history over the lookback as seen, so no push emits one present
        at connect, and emits in the venue's order the fill of each bracket's deal NT has not booked
        to the exit bound to its ticket or occupying its bracket; raises MT5OrderError naming such a
        deal whose fill cannot be built."""
        date_from, date_to = self._lookback()
        deals = await self._deferring_read(
            calls.Call.HISTORY_DEALS_GET, date_from=date_from, date_to=date_to
        )
        owed = [deal for deal in deals if self._owed_bracket_fill(deal)]
        self._seen_deals = {deal.ticket for deal in deals}
        for deal in sorted(owed, key=attrgetter("time_msc", "ticket")):
            try:
                await self._on_deal(deal)
            except Exception as exc:
                raise MT5OrderError(
                    f"deal {deal.ticket}: cannot emit owed bracket fill: {exc}"
                ) from exc

    # ── The account ───────────────────────────────────────────────────────────

    async def _account_loop(self) -> None:
        while True:
            await self._account_turn()
            await asyncio.sleep(self._config.exec_poll_interval_s)

    async def _account_turn(self) -> None:
        """Reports the account when an event owes a report or the refresh period is up. A report the
        hub does not answer stays owed and is logged once until one is answered, any other failure
        with its stack."""
        if self._account_owed or self._clock.timestamp_ns() >= self._account_due_ns:
            try:
                await self._refresh_account()
            except MT5ConnectionError as exc:
                if not self._account_unanswered:
                    self._log.warning(f"account report: {exc}")
                self._account_unanswered = True
            except Exception as exc:
                self._log.exception("account report failed", exc)
            else:
                if self._account_unanswered:
                    self._account_unanswered = False
                    self._log.info("account report: the hub answers again")

    async def _query_account(self, command: QueryAccount) -> None:
        """Answers NT's account query with the account as the venue reports it now."""
        await self._refresh_account()

    # ── The hub session ──────────────────────────────────────────────────────

    def _on_push_frame(self, frame: object) -> None:
        """Feeds a pushed trade transaction to the entry point its type names, as it arrives."""
        if isinstance(frame, binary.TradeTransaction):
            self._on_transaction(frame.transaction, frame.request, frame.result)
        else:
            raise ValueError(f"a {type(frame).__name__} frame on the execution channel")

    def _on_transaction(self, transaction: dict, request: dict, result: dict) -> None:
        """A deal the venue added fills its order, an order the venue deleted or moved to its
        history ends, and a request of this trader's settles the command it answers or links the
        ticket it placed; no other transaction carries an event."""
        kind = TransactionType(transaction["type"])
        if kind == TransactionType.DEAL_ADD:
            self._on_deal_added(transaction["deal"])
        elif kind in (TransactionType.ORDER_DELETE, TransactionType.HISTORY_ADD):
            self._on_order_left(transaction["order"])
        elif kind == TransactionType.REQUEST:
            self._on_request(request, result)

    def _handle(self, handling) -> asyncio.Task:
        """Runs a transaction's handling that reads the venue as a task of its own."""
        task = self._loop.create_task(handling)
        self._handlers.add(task)
        task.add_done_callback(self._handled)
        return task

    def _handled(self, task: asyncio.Task) -> None:
        """Forgets a transaction's handling once it ends, logging the failure it ended in, so the
        stream goes on."""
        self._handlers.discard(task)
        if not task.cancelled() and task.exception() is not None:
            self._log.exception("trade transaction: its handling failed", task.exception())

    def _on_deal_added(self, ticket: int) -> None:
        """Claims a deal the venue added, unless already seen, and emits its fill once read."""
        if ticket not in self._seen_deals:
            self._seen_deals.add(ticket)
            self._handle(self._deal_added(ticket))

    async def _deal_added(self, ticket: int) -> None:
        """Emits the fill of a claimed deal, read from its history by the ticket: the transaction
        carries none of the deal's time, magic, entry, reason or charges. A deal the history does
        not hold yet is left to reconciliation; it and one whose fill cannot be built are unclaimed,
        so a later delivery of it or NT's reconciliation emits it."""
        try:
            deals = await self._deferring_read(calls.Call.HISTORY_DEALS_GET, ticket=ticket)
            if deals:
                await self._on_deal(deals[0])
            else:
                self._seen_deals.discard(ticket)
                self._log.info(f"deal {ticket}: not in the venue's history, left to reconciliation")
        except BaseException:
            self._seen_deals.discard(ticket)
            raise

    def _on_order_left(self, ticket: int) -> None:
        """Reads an order the venue ended, unless the client emitted its end already."""
        if ticket not in self._ended:
            self._handle(self._order_left(ticket))

    async def _order_left(self, ticket: int) -> None:
        """Ends, once, the NT order behind an order of this trader the venue ended other than
        filled, read from its history by the ticket; an order the history does not hold yet ends on
        the transaction that adds it there."""
        historical = await self._deferring_read(calls.Call.HISTORY_ORDERS_GET, ticket=ticket)
        if historical and historical[0].magic == self._magic and ticket not in self._ended:
            self._emit_end(historical[0])

    def _on_request(self, request: dict, result: dict) -> None:
        """Settles the command a request of this trader's answers by its request id. One no command
        awaits is held only for an unanswered command naming the same order or bracket position,
        and taken to the digest lane otherwise."""
        if request["magic"] == self._magic:
            self._release_held()
            pending = self._pending.pop(result["request_id"], None)
            if pending is not None:
                self._settle(pending, result)
            elif self._claimable(request):
                self._held[result["request_id"]] = _Held(request, result, self._loop.time())
            else:
                self._link(request, result)

    def _claimable(self, request: dict) -> bool:
        if request["action"] == mirror.TRADE_ACTION_SLTP:
            return any(
                pending.command in _BRACKET_COMMANDS
                and pending.position_ticket == request["position"]
                for pending in self._unanswered
            )
        elif request["action"] in (mirror.TRADE_ACTION_REMOVE, mirror.TRADE_ACTION_MODIFY):
            return any(
                pending.command in (Command.REMOVE, Command.MODIFY)
                and pending.ticket == request["order"]
                for pending in self._unanswered
            )
        else:
            return any(
                pending.command == Command.PLACE
                and order_comment(pending.order.client_order_id) == request["comment"]
                for pending in self._unanswered
            )

    def _release_held(self) -> None:
        """Takes to the digest lane each held verdict no outstanding answer can claim: every one
        whose own key has no unanswered command, and those held past the bound."""
        now = self._loop.time()
        for request_id, held in list(self._held.items()):
            if not self._claimable(held.request) or now - held.taken > _UNCLAIMED_S:
                del self._held[request_id]
                self._link(held.request, held.result)

    def _link(self, request: dict, result: dict) -> None:
        """Indexes the ticket a completed request placed when the index lacks it and the request's
        comment is the digest of an in-flight NT order — the link a lost answer leaves undone — and
        accepts that order while NT holds it submitted and no accept of it is in flight."""
        if result["retcode"] in _DONE_RETCODES:
            self._index_by_comment(result["order"], request["comment"])
            order = self._indexed_order(result["order"])
            if (
                order is not None
                and order.status == OrderStatus.SUBMITTED
                and order.client_order_id not in self._accepting
            ):
                client_order_id = order.client_order_id
                self._accepting.add(client_order_id)
                accepting = self._handle(self._accept_placed(order, result["order"]))
                # A callback, not a `finally`: a handling cancelled before it starts runs no code.
                accepting.add_done_callback(lambda _: self._accepting.discard(client_order_id))

    async def _accept_placed(self, order: Order, ticket: int) -> None:
        """Accepts an order under the ticket the venue placed it as, when the venue set it up and NT
        still holds the order submitted once the read returns; one the venue holds no record of yet
        is reconciliation's to accept."""
        venue_order = await self._venue_order(ticket, self._deferring_read)
        if venue_order is not None and order.status == OrderStatus.SUBMITTED:
            self._accept(order, venue_order)

    async def _on_deal(self, deal) -> None:
        """Emits the fill a deal carries under the venue order the deal executed: a bracket's deal
        NT has not booked fills the exit bound to its ticket, else the order occupying the bracket,
        whatever magic the venue stamped on it, and any other deal of this trader the order its
        ticket or comment names. A deal of this trader no order of NT's explains is logged and left
        to NT's reconciliation; one whose fill cannot be built raises before anything is emitted."""
        slot = _bracket_slot(deal)
        fill = await self._is_fill(deal, self._deferring_read)
        execution = VenueOrderId(str(deal.order))
        booked = None
        order = None
        if slot is not None:
            booked = _booked(self._cache.orders(venue=self.venue), deal, slot)
            if booked is None:
                order = self._bracket_owner(deal)
        elif fill:
            await self._learn_ticket(deal.order, self._deferring_read)
            order = self._indexed_order(deal.order)
        if order is not None:
            fields = self._fill_fields(order, execution, deal)
            if slot is not None and self._cache.venue_order_id(order.client_order_id) != execution:
                self._bind_to_execution(order, execution, deal.time_msc * 1_000_000)
            self.generate_order_filled(**fields)
            self._publish_figures(deal)
            self._account_owed = True
        elif booked is None and fill:
            self._log.info(
                f"deal {deal.ticket} of order {deal.order}: no order of this trader matches it, "
                "left to reconciliation"
            )

    def _bind_to_execution(self, order: Order, execution: VenueOrderId, ts_event: int) -> None:
        """Gives an exit the ticket of the order the venue executed its bracket with, in NT's index
        and the client's, then as its venue order id: NT applies a fill only under that id."""
        self._cache.add_venue_order_id(order.client_order_id, execution, overwrite=True)
        self._index(int(execution.value), order.client_order_id)
        self.generate_order_updated(
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            execution,
            order.quantity,
            _limit_price(order),
            _trigger_price(order),
            ts_event,
            venue_order_id_modified=True,
        )

    def _log_unresolved(self, ticket: int) -> None:
        if ticket not in self._unresolved:
            self._unresolved.add(ticket)
            self._log.info(f"order {ticket}: no order of this trader matches it")

    def _emit_end(self, venue_order) -> None:
        """Ends the NT order behind a venue order its history ended other than filled, through the
        index or the digest its comment carries, unless NT has closed it already. One matching no NT
        order is logged once."""
        state = _order_state(venue_order)
        if state in _ENDS:
            self._index_by_comment(venue_order.ticket, venue_order.comment)
            order = self._indexed_order(venue_order.ticket)
            if order is None:
                self._log_unresolved(venue_order.ticket)
            elif not order.is_closed:
                self._end(order, venue_order, state)

    def _accept(self, order: Order, venue_order) -> None:
        self.generate_order_accepted(
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            VenueOrderId(str(venue_order.ticket)),
            venue_order.time_setup_msc * 1_000_000,
        )
        self._account_owed = True

    def _end(self, order: Order, venue_order, state: OrderState) -> None:
        self._ended.add(venue_order.ticket)
        # The venue placed the order before ending it, and NT expires only an accepted order.
        if order.status == OrderStatus.SUBMITTED and state != OrderState.REJECTED:
            self._accept(order, venue_order)
        venue_order_id = VenueOrderId(str(venue_order.ticket))
        ts_event = venue_order.time_done_msc * 1_000_000
        if state == OrderState.CANCELED:
            self.generate_order_canceled(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                venue_order_id,
                ts_event,
            )
        elif state == OrderState.EXPIRED:
            self.generate_order_expired(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                venue_order_id,
                ts_event,
            )
        else:
            self.generate_order_rejected(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                f"the venue rejected order {venue_order.ticket}",
                ts_event,
            )
        self._account_owed = True

    def _fill_fields(self, order: Order, venue_order_id: VenueOrderId, deal) -> dict:
        """The OrderFilled a deal of an NT order carries, as generate_order_filled takes it; raises
        for a deal no fill can be built from."""
        instrument = self._instrument(deal.symbol)
        return {
            "strategy_id": order.strategy_id,
            "instrument_id": order.instrument_id,
            "client_order_id": order.client_order_id,
            "venue_order_id": venue_order_id,
            "venue_position_id": PositionId(str(deal.position_id)),
            "trade_id": TradeId(str(deal.ticket)),
            "order_side": _deal_side(deal),
            "order_type": order.order_type,
            "last_qty": instrument.make_qty(deal.volume),
            "last_px": instrument.make_price(deal.price),
            "quote_currency": instrument.quote_currency,
            "commission": self._commission(deal),
            "liquidity_side": _liquidity_side(order.order_type),
            "ts_event": deal.time_msc * 1_000_000,
        }

    async def _refresh_account(self) -> None:
        """Reports the account: its balance and credit in total, its margin locked and the rest
        free, and one account-level margin — the margin the venue states as used as initial, the
        maintenance floor as maintenance; NT's portfolio adds the open positions' unrealised P&L —
        then gives NT's account each traded instrument's leverage. A report that fails stays owed to
        the next account turn, and so does one an event owes while the read is in flight, since the
        answer may predate the event."""
        self._account_owed = False
        try:
            answered = await self._conn.session.request(calls.Call.ACCOUNT_INFO)
            account = AccountSnapshot.from_mt5(answered.result)
            total = Money(account.balance + account.credit, self.base_currency)
            locked = Money(account.margin, self.base_currency)
            free = Money(total.as_decimal() - locked.as_decimal(), self.base_currency)
            margin = MarginBalance(
                initial=Money(account.margin, self.base_currency),
                maintenance=Money(account.margin_maintenance, self.base_currency),
                instrument_id=None,
            )
            self.generate_account_state(
                balances=[AccountBalance(total, locked, free)],
                margins=[margin],
                reported=True,
                ts_event=self._clock.timestamp_ns(),
            )
            self._write_leverages()
        except BaseException:
            self._account_owed = True
            raise
        self._account_due_ns = (
            self._clock.timestamp_ns() + self._config.account_refresh_seconds * 1_000_000_000
        )

    def _traded(self) -> list[InstrumentAny]:
        """The instruments this client's config names as its own: every symbol loaded under
        `load_all`, else those its `load_ids` name — `load_all` first, as NT's provider loads."""
        if self._loads.load_all:
            return self._provider.list_all()
        return [self._provider.find(instrument_id) for instrument_id in self._loads.load_ids]

    def _write_leverages(self) -> None:
        """Gives NT's account, for each instrument this client trades, the leverage its margin stamp
        states: from the definition NT's cache holds, which the data client restates, else from the
        one this client's provider loaded. A stamp below 1 meets NT's refusal."""
        account = self.get_account()
        for loaded in self._traded():
            definition = self._cache.instrument(loaded.id) or loaded
            account.set_leverage(loaded.id, Decimal(definition.info["margin"]["leverage"]))

    # ── Submit ────────────────────────────────────────────────────────────────

    async def _submit_order(self, command: SubmitOrder) -> None:
        """Sends an order as the venue's market deal or pending order, and a reduce-only one as an
        exit of the position the command names, refusing before sending one the venue cannot hold as
        stated."""
        self.generate_order_submitted(
            command.order.strategy_id,
            command.order.instrument_id,
            command.order.client_order_id,
            self._clock.timestamp_ns(),
        )
        refusal = _refusal(command.order, command.position_id)
        if refusal is not None:
            self._reject(command.order, refusal)
        elif command.order.is_reduce_only:
            await self._place_exit(command.order, int(command.position_id.value))
        else:
            await self._place(command.order)

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        """Refuses every order of a list: the venue links no order to another."""
        for order in command.order_list.orders:
            self.generate_order_submitted(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                self._clock.timestamp_ns(),
            )
            self._reject(order, "unsupported: order lists")

    async def _place(self, order: Order) -> None:
        try:
            self._conn.ensure_connected()
            request = await self._new_order_request(order)
        except (MT5ConnectionError, MT5InstrumentError, MT5OrderError) as exc:
            self._reject(order, f"not sent: {exc}")
        else:
            await self._command(self._started(Command.PLACE, order), request)

    async def _new_order_request(self, order: Order) -> dict:
        """The trade request placing an order; raises when the venue cannot be asked for it."""
        instrument = self._instrument(order.instrument_id.symbol.value)
        if order.order_type == OrderType.MARKET:
            request = await self._deal_request(order, instrument)
        else:
            request = {
                "action": mirror.TRADE_ACTION_PENDING,
                "symbol": instrument.raw_symbol.value,
                "volume": order.quantity.as_double(),
                "type": _PENDING_TYPES[(order.order_type, order.side)],
                "magic": self._magic,
                "comment": order_comment(order.client_order_id),
                "type_filling": mirror.ORDER_FILLING_RETURN,
            }
            request |= _pending_prices(order, _limit_price(order), _trigger_price(order))
            request |= _expiry(order)
        return request | {"sl": 0.0, "tp": 0.0}

    async def _deal_request(self, order: Order, instrument: InstrumentAny) -> dict:
        """A market deal of the order's side and quantity at the price that side trades at; raises
        MT5OrderError while the symbol has no quote."""
        request = {
            "action": mirror.TRADE_ACTION_DEAL,
            "symbol": instrument.raw_symbol.value,
            "volume": order.quantity.as_double(),
            "price": await self._market_price(order),
            "deviation": self._config.deviation_points,
            "magic": self._magic,
            "comment": order_comment(order.client_order_id),
            "type_filling": _market_filling(instrument),
        }
        if order.side == OrderSide.BUY:
            request["type"] = mirror.ORDER_TYPE_BUY
        else:
            request["type"] = mirror.ORDER_TYPE_SELL
        return request

    async def _market_price(self, order: Order) -> float:
        """The side's price of NT's cached quote, else of the terminal's last one: instant and
        request execution need a price, market execution ignores it. Raises MT5OrderError while the
        symbol has no quote."""
        quote = self._cache.quote_tick(order.instrument_id)
        if quote is not None:
            if order.side == OrderSide.BUY:
                return quote.ask_price.as_double()
            else:
                return quote.bid_price.as_double()
        last = await self._read(
            calls.Call.SYMBOL_INFO_TICK, symbol=order.instrument_id.symbol.value
        )
        if last.time == 0:
            raise MT5OrderError(f"{order.instrument_id.symbol} has no quote")
        elif order.side == OrderSide.BUY:
            return last.ask
        else:
            return last.bid

    def _reject(self, order: Order, reason: str) -> None:
        self.generate_order_rejected(
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            reason,
            self._clock.timestamp_ns(),
        )

    # ── Exits ─────────────────────────────────────────────────────────────────

    async def _place_exit(self, order: Order, identifier: int) -> None:
        """Sends a reduce-only order as the exit the venue holds for a position: a market order
        closes it, a stop becomes its stop loss and a limit its take profit."""
        if order.order_type == OrderType.MARKET:
            await self._place_close(order, identifier)
        elif order.order_type == OrderType.STOP_MARKET:
            await self._place_bracket(order, identifier, Slot.SL, order.trigger_price)
        else:
            await self._place_bracket(order, identifier, Slot.TP, order.price)

    async def _place_close(self, order: Order, identifier: int) -> None:
        try:
            self._conn.ensure_connected()
            request = await self._close_request(order, identifier)
        except (MT5ConnectionError, MT5InstrumentError, MT5OrderError) as exc:
            self._reject(order, f"not sent: {exc}")
        else:
            await self._command(self._started(Command.PLACE, order), request)

    async def _close_request(self, order: Order, identifier: int) -> dict:
        """The deal closing the order's quantity of a position, whatever brackets stand; raises
        MT5OrderError for a position the venue does not hold."""
        instrument = self._instrument(order.instrument_id.symbol.value)
        position = await self._held_position(identifier, order.instrument_id.symbol.value)
        return await self._deal_request(order, instrument) | {"position": position.ticket}

    async def _place_bracket(self, order: Order, identifier: int, slot: Slot, level: Price) -> None:
        pending = self._started(Command.BRACKET, order, slot=slot, identifier=identifier)
        await self._bracket_command(pending, identifier, level)

    async def _bracket_command(self, pending: _Pending, identifier: int, level: Price) -> None:
        """Sends a started bracket command setting its slot of a position's bracket to `level`
        beside the other slot's level; one on a position the venue does not hold is rejected
        unsent."""
        try:
            self._conn.ensure_connected()
            position = await self._held_position(
                identifier, pending.order.instrument_id.symbol.value
            )
            other = self._other_level(pending, identifier)
        except (MT5ConnectionError, MT5OrderError) as exc:
            self._finished(pending)
            self._rejected(pending, f"not sent: {exc}")
        except BaseException:
            self._finished(pending)
            raise
        else:
            request = _sltp_request(position, pending.slot, level, other, self._magic)
            await self._command(pending, request)

    def _other_level(self, pending: _Pending, identifier: int) -> Price | None:
        """The other slot's latest intended level, else its proven level or NT's standing level."""
        slot = _other_slot(pending.slot)
        key = (identifier, slot)
        for exit_order in reversed(self._exits(identifier, slot)):
            placing = self._placing(exit_order)
            if not exit_order.is_closed and (
                exit_order.status != OrderStatus.INITIALIZED
                or (placing is not None and placing.position_ticket is not None)
                or key in self._proven
            ):
                changing = [
                    command
                    for command in (*self._unanswered, *self._pending.values())
                    if command.command in (Command.AMEND, Command.CLEAR)
                    and command.order.client_order_id == exit_order.client_order_id
                ]
                if changing:
                    return max(changing, key=attrgetter("sequence")).level
                elif key in self._proven:
                    return self._proven[key]
                else:
                    return _exit_level(exit_order)
        return None

    async def _modify_exit(self, order: Order, exit_id: _ExitId, command: ModifyOrder) -> None:
        """Moves the bracket an exit occupies to the level the modify states. The bracket has no
        volume, so a quantity the modify states is not sent and is reported as stated."""
        refusal = self._not_occupying(order, exit_id)
        if refusal is not None:
            self._modify_rejected(order, order.venue_order_id, refusal)
        else:
            await self._amend_bracket(order, exit_id, command)

    async def _amend_bracket(self, order: Order, exit_id: _ExitId, command: ModifyOrder) -> None:
        level = _stated_level(command, exit_id.slot)
        if level is None:
            try:
                self._conn.ensure_connected()
                await self._held_position(exit_id.identifier, order.instrument_id.symbol.value)
            except (MT5ConnectionError, MT5OrderError) as exc:
                self._modify_rejected(order, order.venue_order_id, f"not sent: {exc}")
            else:
                self._exit_updated(order, exit_id.slot, command.quantity, level)
                await self._refresh_account()
        else:
            pending = self._started(
                Command.AMEND,
                order,
                slot=exit_id.slot,
                identifier=exit_id.identifier,
                quantity=command.quantity,
                level=level,
            )
            await self._bracket_command(pending, exit_id.identifier, level)

    def _exit_updated(
        self, order: Order, slot: Slot, quantity: Quantity | None, level: Price | None
    ) -> None:
        price, trigger = _exit_prices(order, slot, level)
        self.generate_order_updated(
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            order.venue_order_id,
            _stated(quantity, order.quantity),
            price,
            trigger,
            self._clock.timestamp_ns(),
        )

    async def _cancel_exit(self, order: Order, exit_id: _ExitId) -> None:
        """Clears the bracket an exit occupies; a cancel never closes a position."""
        refusal = self._not_occupying(order, exit_id)
        if refusal is not None:
            self._cancel_rejected(order, order.venue_order_id, refusal)
        else:
            await self._clear_bracket(order, exit_id)

    async def _clear_bracket(self, order: Order, exit_id: _ExitId) -> None:
        pending = self._started(
            Command.CLEAR, order, slot=exit_id.slot, identifier=exit_id.identifier
        )
        try:
            self._conn.ensure_connected()
            position = await self._position(exit_id.identifier, order.instrument_id.symbol.value)
            deals = ()
            other = None
            if position is None:
                deals = await self._read(calls.Call.HISTORY_DEALS_GET, position=exit_id.identifier)
            else:
                other = self._other_level(pending, exit_id.identifier)
        except MT5ConnectionError as exc:
            self._finished(pending)
            self._rejected(pending, f"not sent: {exc}")
        except BaseException:
            self._finished(pending)
            raise
        else:
            if position is not None:
                request = _sltp_request(position, exit_id.slot, None, other, self._magic)
                await self._command(pending, request)
            else:
                self._finished(pending)
                self._cancel_closed(order, exit_id, deals)
                await self._refresh_account()

    def _cancel_closed(self, order: Order, exit_id: _ExitId, deals) -> None:
        """Answers the cancel of an exit whose position the venue no longer holds, from the
        position's deals: the venue dropped the bracket with the position, so the exit is canceled —
        unless its bracket closed the position by a deal NT has yet to book to it."""
        closing = _closing_deal(deals)
        if closing is None:
            self._cancel_rejected(
                order, order.venue_order_id, f"the venue holds no position {exit_id.identifier}"
            )
        elif _bracket_slot(closing) == exit_id.slot and _owes_fills(
            self._cache.orders(venue=self.venue), deals, exit_id.slot
        ):
            self._cancel_rejected(
                order, order.venue_order_id, f"its bracket closed position {exit_id.identifier}"
            )
        else:
            self.generate_order_canceled(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                order.venue_order_id,
                closing.time_msc * 1_000_000,
            )

    def _not_occupying(self, order: Order, exit_id: _ExitId) -> str | None:
        """None while an exit order occupies its position's bracket; else why it does not: the state
        NT closed it in, or the later order that took its place."""
        occupant = self._occupant(exit_id.identifier, exit_id.slot)
        if not order.is_open:
            return f"the order is {order.status_string()}"
        elif occupant.client_order_id != order.client_order_id:
            return f"{occupant.venue_order_id} took its place"
        else:
            return None

    def _occupant(self, identifier: int, slot: Slot) -> Order | None:
        """The exit order occupying a position's bracket: of those NT holds open, the latest."""
        held = _bracket_orders(self._cache.orders_open(venue=self.venue), identifier, slot)
        if held:
            return held[max(held)]
        else:
            return None

    def _owed_bracket_fill(self, deal) -> bool:
        """Whether a deal is a bracket's that no order of NT's has booked, while an exit is bound to
        its ticket or occupies the bracket."""
        slot = _bracket_slot(deal)
        owner = None
        if slot is not None and _booked(self._cache.orders(venue=self.venue), deal, slot) is None:
            owner = self._bracket_owner(deal)
        return owner is not None

    def _exits(self, identifier: int, slot: Slot) -> list[Order]:
        """Every exit NT holds or held in a slot of a position's bracket, in any state, by when each
        was created: its reduce-only orders of this venue sent against the position in that slot."""
        exits = [
            order
            for order in self._cache.orders_for_position(PositionId(str(identifier)))
            if order.instrument_id.venue == self.venue and _exit_slot(order) == slot
        ]
        return sorted(exits, key=lambda order: (order.ts_init, order.client_order_id.value))

    def _stands(self, order: Order) -> bool:
        """Whether an exit holds or may hold its bracket: NT has not closed it, and one NT holds
        unsubmitted only while this client places it — NT caches an order before it hands it over
        and applies the submit the client emits after."""
        return not order.is_closed and (
            order.status != OrderStatus.INITIALIZED or self._placing(order) is not None
        )

    def _placements(self) -> dict[ClientOrderId, _Pending]:
        """The commands in flight placing an exit, by the exit's client order id."""
        return {
            pending.order.client_order_id: pending
            for pending in (*self._unanswered, *self._pending.values())
            if pending.command == Command.BRACKET
        }

    def _placing(self, order: Order) -> _Pending | None:
        """The command in flight placing an exit, if any."""
        return self._placements().get(order.client_order_id)

    def _displaced(self, order: Order, identifier: int, slot: Slot) -> Order | None:
        """The exit a placement took its bracket from: the latest standing before it in its slot."""
        exits = self._exits(identifier, slot)
        for earlier in reversed(exits[: exits.index(order)]):
            if self._stands(earlier):
                return earlier
        return None

    def _exit_venue_order_id(self, order: Order, identifier: int, slot: Slot) -> VenueOrderId:
        """An exit's synthetic venue order id, its generation its place among every exit NT holds of
        the slot, so exits in flight together take distinct ids and a restart derives the same."""
        generation = self._exits(identifier, slot).index(order) + 1
        return _ExitId(identifier, slot, generation).venue_order_id

    # ── Modify ────────────────────────────────────────────────────────────────

    async def _modify_order(self, command: ModifyOrder) -> None:
        """Moves a pending order's prices at the venue, which cannot change an order's quantity, and
        an exit's level in its position's bracket."""
        order = self._cache.order(command.client_order_id)
        exit_id = _exit_id_of(order)
        ticket = self._ticket(order)
        if exit_id is not None:
            await self._modify_exit(order, exit_id, command)
        elif command.quantity is not None and command.quantity != order.quantity:
            self._modify_rejected(order, _venue_order_id(ticket), "unsupported: quantity changes")
        elif order.order_type not in _PENDING_ORDER_TYPES:
            self._modify_rejected(
                order,
                _venue_order_id(ticket),
                f"unsupported: modifying a {order_type_to_str(order.order_type)}",
            )
        elif ticket is None:
            self._modify_rejected(order, None, "no venue order is known for it")
        else:
            await self._modify_resting(order, ticket, command)

    async def _modify_resting(self, order: Order, ticket: int, command: ModifyOrder) -> None:
        try:
            self._conn.ensure_connected()
            refusal = await self._not_resting(ticket)
        except MT5ConnectionError as exc:
            self._modify_rejected(order, _venue_order_id(ticket), f"not sent: {exc}")
        else:
            if refusal is None:
                price = _stated(command.price, _limit_price(order))
                trigger = _stated(command.trigger_price, _trigger_price(order))
                # The symbol routes the request's transaction through that symbol's EA, and the
                # magic marks the transaction this trader's.
                request = {
                    "action": mirror.TRADE_ACTION_MODIFY,
                    "symbol": order.instrument_id.symbol.value,
                    "order": ticket,
                    "magic": self._magic,
                    "sl": 0.0,
                    "tp": 0.0,
                }
                request |= _pending_prices(order, price, trigger) | _expiry(order)
                pending = self._started(
                    Command.MODIFY, order, ticket=ticket, price=price, trigger=trigger
                )
                await self._command(pending, request)
            else:
                self._modify_rejected(order, _venue_order_id(ticket), refusal)
                await self._refresh_account()

    def _modify_rejected(
        self, order: Order, venue_order_id: VenueOrderId | None, reason: str
    ) -> None:
        self.generate_order_modify_rejected(
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            venue_order_id,
            reason,
            self._clock.timestamp_ns(),
        )

    # ── Cancel ────────────────────────────────────────────────────────────────

    async def _cancel_order(self, command: CancelOrder) -> None:
        """Removes a pending order from the venue, and an exit from its position's bracket; a cancel
        never closes a position."""
        await self._cancel(self._cache.order(command.client_order_id))

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        """Removes the commanding strategy's pending orders on the instrument, of the command's side
        when it names one; the other strategies' orders under the trader stay."""
        try:
            self._conn.ensure_connected()
            venue_orders = await self._read(
                calls.Call.ORDERS_GET, symbol=command.instrument_id.symbol.value
            )
        except MT5ConnectionError as exc:
            for order in self._cache.orders_open(venue=self.venue):
                if (
                    order.instrument_id == command.instrument_id
                    and order.order_type in _PENDING_ORDER_TYPES
                    and not order.is_reduce_only
                    and _commanded(order, command)
                ):
                    self._cancel_rejected(order, order.venue_order_id, f"not sent: {exc}")
        else:
            ours = [venue_order for venue_order in venue_orders if venue_order.magic == self._magic]
            removes = []
            for venue_order in ours:
                order = self._order_behind(venue_order)
                if order is not None and _commanded(order, command):
                    removes.append(self._remove(order, venue_order.ticket))
            await asyncio.gather(*removes)

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        """Removes each pending order the batch names, as a cancel of each would."""
        await asyncio.gather(
            *(self._cancel(self._cache.order(cancel.client_order_id)) for cancel in command.cancels)
        )

    async def _cancel(self, order: Order) -> None:
        exit_id = _exit_id_of(order)
        ticket = self._ticket(order)
        if exit_id is not None:
            await self._cancel_exit(order, exit_id)
        elif ticket is None:
            self._cancel_rejected(order, None, "no venue order is known for it")
        else:
            await self._remove(order, ticket)

    async def _remove(self, order: Order, ticket: int) -> None:
        try:
            self._conn.ensure_connected()
            refusal = await self._not_resting(ticket)
        except MT5ConnectionError as exc:
            self._cancel_rejected(order, _venue_order_id(ticket), f"not sent: {exc}")
        else:
            if refusal is None:
                # The symbol routes the request's transaction through that symbol's EA, and the
                # magic marks the transaction this trader's.
                request = {
                    "action": mirror.TRADE_ACTION_REMOVE,
                    "symbol": order.instrument_id.symbol.value,
                    "order": ticket,
                    "magic": self._magic,
                }
                await self._command(self._started(Command.REMOVE, order, ticket=ticket), request)
            else:
                self._cancel_rejected(order, _venue_order_id(ticket), refusal)
                await self._refresh_account()

    def _cancel_rejected(
        self, order: Order, venue_order_id: VenueOrderId | None, reason: str
    ) -> None:
        self.generate_order_cancel_rejected(
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            venue_order_id,
            reason,
            self._clock.timestamp_ns(),
        )

    async def _not_resting(self, ticket: int) -> str | None:
        """None while the venue rests an order under the ticket; else why it cannot act on one — the
        state its history ended it in, or that it holds no such order."""
        if await self._read(calls.Call.ORDERS_GET, ticket=ticket):
            return None
        historical = await self._read(calls.Call.HISTORY_ORDERS_GET, ticket=ticket)
        if historical:
            return f"the order is {_order_state(historical[0])}"
        else:
            return f"the venue holds no order {ticket}"

    # ── Commands ──────────────────────────────────────────────────────────────

    def _started(self, command: Command, order: Order, **fields) -> _Pending:
        """A command started, unanswered until the terminal answers its request."""
        self._command_sequence += 1
        pending = _Pending(command, order, self._command_sequence, **fields)
        self._unanswered.append(pending)
        return pending

    def _finished(self, pending: _Pending) -> None:
        """Ends a started command whose request was not sent."""
        self._unanswered.remove(pending)
        self._release_held()

    async def _command(self, pending: _Pending, request: dict) -> None:
        """Sends a started command's request and takes the terminal's answer: a request it sent
        awaits its verdict, one it refused or never sent is rejected, and one whose answer was lost
        emits nothing, left to NT's in-flight check."""
        if pending.command in _BRACKET_COMMANDS:
            pending.position_ticket = request["position"]
        try:
            sent = await self._sent(request)
        except BaseException:
            self._finished(pending)
            raise
        self._unanswered.remove(pending)
        if sent.outcome == SendOutcome.SENT:
            self._sent_for_verdict(pending, sent.result.request_id)
        else:
            self._release_held()
            await self._answered_unsent(pending, sent)

    def _sent_for_verdict(self, pending: _Pending, request_id: int) -> None:
        """Settles a command the terminal sent with the verdict held for it, else keeps it for its
        verdict, once the held verdicts no answer can claim any more are released."""
        held = self._held.pop(request_id, None)
        self._release_held()
        if held is not None:
            self._settle(pending, held.result)
        else:
            self._pending[request_id] = pending

    async def _answered_unsent(self, pending: _Pending, sent: _Sent) -> None:
        """Emits what the terminal's answer proves of a request it did not send: a refusal or a
        request that never reached the venue rejects the command, and a lost answer emits nothing.
        """
        if sent.outcome == SendOutcome.REFUSED:
            self._rejected(pending, sent.reason)
            await self._refresh_account()
        elif sent.outcome == SendOutcome.NOT_SENT:
            self._rejected(pending, sent.reason)
        else:
            if pending.command in _BRACKET_COMMANDS:
                self._proven.pop((pending.identifier, pending.slot), None)
            self._log.warning(
                f"{pending.order.client_order_id!r} {pending.command}: {sent.reason}; {_LOST}"
            )

    def _settle(self, pending: _Pending, result: dict) -> None:
        """Emits what the venue's verdict on a command proves: what the command did, its refusal, or
        nothing for a verdict that proves neither."""
        outcome = _verdict(pending.command, result["retcode"])
        reason = _retcode_reason(result["retcode"], result["comment"])
        if outcome == SendOutcome.DONE:
            self._done(pending, result["order"])
        elif outcome == SendOutcome.LOST:
            if pending.command in _BRACKET_COMMANDS:
                self._proven.pop((pending.identifier, pending.slot), None)
            self._log.warning(
                f"{pending.order.client_order_id!r} {pending.command}: {reason}; {_LOST}"
            )
        else:
            self._rejected(pending, reason)
            self._handle(self._refresh_account())

    def _done(self, pending: _Pending, ticket: int) -> None:
        """Emits what a command the venue completed did; `ticket` is the order a placement
        placed."""
        ts_event = self._clock.timestamp_ns()
        if pending.command == Command.BRACKET:
            self._proven[(pending.identifier, pending.slot)] = _exit_level(pending.order)
        elif pending.command in (Command.AMEND, Command.CLEAR):
            self._proven[(pending.identifier, pending.slot)] = pending.level
        if pending.command == Command.PLACE:
            self._index(ticket, pending.order.client_order_id)
            self._accepted(pending.order, VenueOrderId(str(ticket)), ts_event)
        elif pending.command == Command.BRACKET:
            venue_order_id = self._exit_venue_order_id(
                pending.order, pending.identifier, pending.slot
            )
            self._accepted(pending.order, venue_order_id, ts_event)
            # The venue holds one bracket of each kind: setting it took the place of the last.
            displaced = self._displaced(pending.order, pending.identifier, pending.slot)
            if displaced is not None:
                self.generate_order_canceled(
                    displaced.strategy_id,
                    displaced.instrument_id,
                    displaced.client_order_id,
                    displaced.venue_order_id,
                    ts_event,
                )
        elif pending.command == Command.AMEND:
            self._exit_updated(pending.order, pending.slot, pending.quantity, pending.level)
        elif pending.command == Command.CLEAR:
            self.generate_order_canceled(
                pending.order.strategy_id,
                pending.order.instrument_id,
                pending.order.client_order_id,
                pending.order.venue_order_id,
                ts_event,
            )
        elif pending.command == Command.MODIFY:
            self.generate_order_updated(
                pending.order.strategy_id,
                pending.order.instrument_id,
                pending.order.client_order_id,
                VenueOrderId(str(pending.ticket)),
                pending.order.quantity,
                pending.price,
                pending.trigger,
                ts_event,
            )
        elif pending.ticket not in self._ended:
            # Its ORDER_DELETE and HISTORY_ADD come before or after the verdict; the end is emitted
            # once.
            self._ended.add(pending.ticket)
            self.generate_order_canceled(
                pending.order.strategy_id,
                pending.order.instrument_id,
                pending.order.client_order_id,
                VenueOrderId(str(pending.ticket)),
                ts_event,
            )
        self._handle(self._refresh_account())

    def _accepted(self, order: Order, venue_order_id: VenueOrderId, ts_event: int) -> None:
        """Accepts an order the venue completed, unless NT holds it filled or ended already: its
        fill's deal or its end can come before the verdict, and NT accepts no order after either."""
        if order.is_closed:
            self._log.debug(
                f"{order.client_order_id!r}: its verdict found it {order.status_string()} already"
            )
        elif order.status != OrderStatus.PARTIALLY_FILLED:
            self.generate_order_accepted(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                venue_order_id,
                ts_event,
            )

    def _rejected(self, pending: _Pending, reason: str) -> None:
        """Rejects a command as the event of its kind: the order's, its modify's or its cancel's."""
        if pending.command in (Command.PLACE, Command.BRACKET):
            self._reject(pending.order, reason)
        elif pending.command == Command.AMEND:
            self._modify_rejected(pending.order, pending.order.venue_order_id, reason)
        elif pending.command == Command.MODIFY:
            self._modify_rejected(pending.order, VenueOrderId(str(pending.ticket)), reason)
        elif pending.command == Command.CLEAR:
            self._cancel_rejected(pending.order, pending.order.venue_order_id, reason)
        else:
            self._cancel_rejected(pending.order, VenueOrderId(str(pending.ticket)), reason)

    async def _sent(self, request: dict) -> _Sent:
        """Sends a trade request on the hub session and classifies what the terminal's answer
        proves; a session not connected raises RuntimeError."""
        try:
            answered = await self._conn.session.request(calls.Call.ORDER_SEND, request=request)
        except _LOST_ANSWERS as exc:
            return _Sent(SendOutcome.LOST, str(exc))
        except _UNSENT_ANSWERS as exc:
            return _Sent(SendOutcome.NOT_SENT, f"not sent: {exc}")
        else:
            reason = _retcode_reason(answered.result.retcode, answered.result.comment)
            if answered.result.retcode == mirror.TRADE_RETCODE_PLACED:
                return _Sent(SendOutcome.SENT, reason, answered.result)
            else:
                return _Sent(SendOutcome.REFUSED, reason, answered.result)

    # ── Reports ───────────────────────────────────────────────────────────────

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        """The report of the order a command names: an exit's from the bracket it occupies, else
        that of the venue order the command's ticket, its exit's ticket, or its client order id's
        digest names among the resting orders and the lookback's history; None when the venue holds
        none."""
        if command.client_order_id is None and command.venue_order_id is None:
            raise ValueError("an order status report needs a client or a venue order id")
        self._conn.ensure_connected()
        exit_order = self._exit_named(command)
        exit_report = None
        if exit_order is not None:
            exit_report = await self._exit_report(exit_order)
        if exit_report is not None:
            return exit_report
        else:
            return await self._ticket_report(command, exit_order)

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        """This trader's resting orders, with its orders in the venue's history over the command's
        window unless it asks for open orders only, one report per ticket; and the exits NT holds
        open, each from the bracket it occupies. An exit the venue executed under one or more of
        those tickets reports once, in their place."""
        self._conn.ensure_connected()
        if command.instrument_id is None:
            resting = await self._read(calls.Call.ORDERS_GET)
        else:
            resting = await self._read(
                calls.Call.ORDERS_GET, symbol=command.instrument_id.symbol.value
            )
        venue_orders = {order.ticket: order for order in resting if order.magic == self._magic}
        if not command.open_only:
            date_from, date_to = self._window(command)
            historical = await self._read(
                calls.Call.HISTORY_ORDERS_GET, date_from=date_from, date_to=date_to
            )
            ownership = await _fan_out(*(self._is_ours(order, self._read) for order in historical))
            for order, ours in zip(historical, ownership, strict=True):
                if ours and _in_scope(order.symbol, command.instrument_id):
                    venue_orders.setdefault(order.ticket, order)
        reports = []
        executed = {}
        for venue_order in sorted(venue_orders.values(), key=attrgetter("ticket")):
            if self._provider.get_instrument(venue_order.symbol) is None:
                self._log.debug(
                    f"Skipping order status report for instrument not loaded: {venue_order.symbol}"
                )
                continue
            exit_order = self._bound_exit(venue_order.ticket)
            if exit_order is None:
                reports.append(self._venue_order_report(venue_order))
            else:
                executed[exit_order.client_order_id] = exit_order
        exit_reports = {
            report.client_order_id: report
            for report in await self._exit_reports(command.instrument_id)
        }
        missing = [
            exit_order
            for client_order_id, exit_order in executed.items()
            if client_order_id not in exit_reports
        ]
        completed = await _fan_out(*(self._executed_exit_report(order) for order in missing))
        exit_reports.update(
            (order.client_order_id, report)
            for order, report in zip(missing, completed, strict=True)
        )
        for report in exit_reports.values():
            if report.is_open or not command.open_only:
                reports.append(report)

        def report_key(report):
            exit_id = _exit_id(report.venue_order_id)
            if exit_id is None:
                return int(report.venue_order_id.value), "", 0
            else:
                return exit_id.identifier, exit_id.slot.value, exit_id.generation

        return sorted(reports, key=report_key)

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        """The fills of this trader's deals in the venue's history over the command's window, each
        under the venue order the deal executed: a bracket's deal fills the order NT booked it to,
        else the exit bound to its ticket, else the order occupying the bracket, and answers a
        command naming that order's synthetic id too. Each reported deal's figures are published
        once every read has answered, in ticket order; none when a read fails."""
        self._conn.ensure_connected()
        date_from, date_to = self._window(command)
        deals = await self._read(calls.Call.HISTORY_DEALS_GET, date_from=date_from, date_to=date_to)

        async def report(deal):
            owner = self._bracket_owner(deal)
            if (
                (owner is not None or await self._is_fill(deal, self._read))
                and _in_scope(deal.symbol, command.instrument_id)
                and _of_order(deal, owner, command.venue_order_id)
            ):
                if self._provider.get_instrument(deal.symbol) is None:
                    self._log.debug(
                        f"Skipping fill report for instrument not loaded: {deal.symbol}"
                    )
                else:
                    return await self._fill_report(deal, owner)
            return None

        ordered = sorted(deals, key=attrgetter("ticket"))
        reports = await _fan_out(*(report(deal) for deal in ordered))
        returned = []
        for deal, fill_report in zip(ordered, reports, strict=True):
            if fill_report is not None:
                returned.append(fill_report)
                self._publish_figures(deal)
        return returned

    def _on_recovery(self, recovery: DealsRecovery) -> None:
        """Recovers the deals of the position a consumer asks for, over this client's session; one
        asked while `_RECOVERIES_IN_FLIGHT` are read is not read, left to the consumer's re-ask."""
        if len(self._recovering) < _RECOVERIES_IN_FLIGHT:
            task = self._handle(self._recover(recovery))
            self._recovering.add(task)
            task.add_done_callback(self._recovering.discard)
        else:
            self._log.debug(
                f"position {recovery.position}: {_RECOVERIES_IN_FLIGHT} recoveries in flight, "
                "left to the next ask"
            )

    async def _recover(self, recovery: DealsRecovery) -> None:
        """Publishes the figures of every deal of the recovery's position, read from its symbol's
        history EA and asked again while the hub defers it: the whole reply or nothing. A reply
        refused, malformed or later than the recovery's deadline publishes nothing and is logged
        once."""
        try:
            async with asyncio.timeout(_RECOVERY_DEADLINE_S):
                deals = await self._deferring_read(
                    calls.Call.HISTORY_DEALS_RECOVER,
                    position=recovery.position,
                    symbol=recovery.symbol,
                )
            figures = tuple(deal_figures(deal) for deal in deals)
        except (TimeoutError, MT5ConnectionError, MT5InstrumentError) as failed:
            self._log.warning(
                f"position {recovery.position}: its deals were not recovered: {failed!r}"
            )
        else:
            for deal in figures:
                self._msgbus.publish(topic=deals_topic(self.venue), msg=deal)

    def _publish_figures(self, deal) -> None:
        """Publishes the figures of a deal a fill or a fill report was built from, so a consumer
        reads what the deal booked without reading the venue again."""
        self._msgbus.publish(topic=deals_topic(self.venue), msg=deal_figures(deal))

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        """One report per venue position of this trader: the venue hedges each under its own
        identifier."""
        self._conn.ensure_connected()
        reports = []
        for position in await self._venue_positions(command.instrument_id):
            if self._provider.get_instrument(position.symbol) is None:
                self._log.debug(
                    f"Skipping position status report for instrument not loaded: {position.symbol}"
                )
                continue
            if position.magic == self._magic:
                reports.append(self._position_report(position))
        return reports

    async def _ticket_report(
        self, command: GenerateOrderStatusReport, exit_order: Order | None
    ) -> OrderStatusReport | None:
        """The report of the venue order a command names by its ticket, else under the ticket of its
        exit order, else by its client order id's digest; None when the venue holds none."""
        ticket = self._report_ticket(command)
        if ticket is None and exit_order is not None:
            ticket = self._ticket(exit_order)
        venue_order = None
        if ticket is not None:
            venue_order = await self._venue_order(ticket, self._read)
        elif command.client_order_id is not None:
            venue_order = await self._venue_order_by_comment(order_comment(command.client_order_id))
        if venue_order is None:
            return None
        elif not await self._is_ours(venue_order, self._read):
            raise MT5OrderError(f"order {venue_order.ticket} carries another trader's magic")
        else:
            return await self._order_report(venue_order)

    def _exit_named(self, command: GenerateOrderStatusReport) -> Order | None:
        """NT's exit order a report command names: by its client order id, a venue order id NT
        indexes it under, or the synthetic id it holds or held, which NT's index no longer carries
        once rebuilt after the order took its execution's ticket."""
        client_order_id = command.client_order_id
        if client_order_id is None:
            client_order_id = self._cache.client_order_id(command.venue_order_id)
        exit_id = _exit_id(command.venue_order_id)
        order = None
        if client_order_id is not None:
            order = self._cache.order(client_order_id)
        elif exit_id is not None:
            in_bracket = _bracket_orders(
                self._cache.orders(venue=self.venue), exit_id.identifier, exit_id.slot
            )
            order = in_bracket.get(exit_id.generation)
        if order is not None and _exit_id_of(order) is not None:
            return order
        else:
            return None

    async def _exit_report(self, order: Order) -> OrderStatusReport | None:
        """An exit order's report from the bracket it occupied; None when the bracket reports
        nothing for it, or the venue knows nothing of its position."""
        exit_id = _exit_id_of(order)
        position = await self._position(exit_id.identifier, order.instrument_id.symbol.value)
        reports = await self._bracket_reports(
            exit_id.identifier, exit_id.slot, self._cache.orders(venue=self.venue), position
        )
        for report in reports:
            if report.client_order_id == order.client_order_id:
                return report
        return None

    async def _exit_reports(self, instrument_id: InstrumentId | None) -> list[OrderStatusReport]:
        """The exit orders NT holds open, each reported from the bracket it occupies."""
        orders = self._cache.orders(venue=self.venue, instrument_id=instrument_id)
        brackets = set()
        for order in orders:
            exit_id = _exit_id_of(order)
            if exit_id is not None and order.is_open:
                brackets.add((exit_id.identifier, exit_id.slot))
        reports = []
        if brackets:
            positions = {
                position.identifier: position
                for position in await self._venue_positions(instrument_id)
            }
            reads = []
            for identifier, slot in sorted(brackets):
                position = positions.get(identifier)
                if position is not None and self._provider.get_instrument(position.symbol) is None:
                    self._log.debug(
                        f"Skipping bracket report for instrument not loaded: {position.symbol}"
                    )
                    continue
                reads.append(self._bracket_reports(identifier, slot, orders, position))
            for bracket in await _fan_out(*reads):
                reports += bracket
        return reports

    async def _bracket_reports(
        self, identifier: int, slot: Slot, orders: list[Order], position
    ) -> list[OrderStatusReport]:
        """Reports the exit orders among `orders` in one bracket of a position from what the venue
        holds for it, open or closed; a position the venue knows nothing of reports nothing."""
        in_bracket = _bracket_orders(orders, identifier, slot)
        deals = ()
        if position is None:
            deals = await self._read(calls.Call.HISTORY_DEALS_GET, position=identifier)
        closing = _closing_deal(deals)
        if position is not None:
            return self._open_bracket_reports(identifier, slot, in_bracket, position)
        elif closing is not None:
            return self._closed_bracket_reports(identifier, slot, in_bracket, deals, closing)
        else:
            return []

    def _open_bracket_reports(
        self, identifier: int, slot: Slot, in_bracket: dict[int, Order], position
    ) -> list[OrderStatusReport]:
        """An open position's bracket: while the venue sets it, the latest order NT holds open
        occupies it at the venue's level; every other order NT holds open is canceled."""
        held = {generation: order for generation, order in in_bracket.items() if order.is_open}
        level = _level(position, slot)
        ts_last = self._clock.timestamp_ns()
        occupant = None
        standing = None
        if level != 0 and held:
            occupant = held[max(held)]
            standing = self._instrument(position.symbol).make_price(level)
        reports = []
        for order in held.values():
            if order is occupant:
                reports.append(
                    self._exit_order_report(
                        identifier, slot, order, _standing_status(order), ts_last, level=standing
                    )
                )
            else:
                reports.append(
                    self._exit_order_report(identifier, slot, order, OrderStatus.CANCELED, ts_last)
                )
        return reports

    def _closed_bracket_reports(
        self, identifier: int, slot: Slot, in_bracket: dict[int, Order], deals, closing
    ) -> list[OrderStatusReport]:
        """A closed position's bracket. When its own deals closed the position, the order bound to
        the execution that closed it reports FILLED by its executions' deals, and until an order is
        bound the occupant stands at its own level; every other order NT holds open, and every one
        when another deal closed the position, is canceled."""
        held = {generation: order for generation, order in in_bracket.items() if order.is_open}
        bound = None
        occupant = None
        if _bracket_slot(closing) == slot:
            bound = self._bound_exit(closing.order)
            # The order NT holds takes the ticket only once NT applies the bind's update.
            if bound is not None and _exit_id(bound.venue_order_id) is not None:
                bound = None
            if bound is None and held:
                occupant = held[max(held)]
        ts_last = closing.time_msc * 1_000_000
        reports = []
        for order in in_bracket.values():
            if order is bound:
                instrument = self._instrument(order.instrument_id.symbol.value)
                filled, avg_px = _execution_fills(self._executions(deals, order), instrument)
                reports.append(
                    self._exit_order_report(
                        identifier,
                        slot,
                        order,
                        OrderStatus.FILLED,
                        ts_last,
                        filled=filled,
                        avg_px=avg_px,
                    )
                )
            elif order is occupant:
                reports.append(
                    self._exit_order_report(
                        identifier, slot, order, _standing_status(order), ts_last
                    )
                )
            elif order.is_open:
                reports.append(
                    self._exit_order_report(identifier, slot, order, OrderStatus.CANCELED, ts_last)
                )
        return reports

    def _exit_order_report(
        self,
        identifier: int,
        slot: Slot,
        order: Order,
        status: OrderStatus,
        ts_last: int,
        level: Price | None = None,
        filled: Quantity | None = None,
        avg_px: Decimal | None = None,
    ) -> OrderStatusReport:
        """An exit order's report under its venue order id, for its whole quantity: at the venue's
        `level` when one is stated, else at its own; filled by what NT booked to it, or by the
        `filled` volume its bracket's executions closed at their average price when stated."""
        price, trigger = _exit_prices(order, slot, level)
        if trigger is None:
            trigger_type = TriggerType.NO_TRIGGER
        else:
            trigger_type = TriggerType.DEFAULT
        if filled is None:
            filled_qty = order.filled_qty
        else:
            filled_qty = filled
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=order.instrument_id,
            venue_order_id=order.venue_order_id,
            venue_position_id=PositionId(str(identifier)),
            order_side=order.side,
            order_type=order.order_type,
            time_in_force=order.time_in_force,
            order_status=status,
            quantity=order.quantity,
            filled_qty=filled_qty,
            report_id=UUID4(),
            ts_accepted=order.ts_accepted,
            ts_last=ts_last,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=order.client_order_id,
            price=price,
            trigger_price=trigger,
            trigger_type=trigger_type,
            avg_px=avg_px,
            post_only=False,
            reduce_only=True,
        )

    def _bracket_owner(self, deal) -> Order | None:
        """The exit order a bracket's deal fills: the order NT booked it to, else the exit bound to
        its ticket, else the order occupying the bracket; None for any other deal."""
        slot = _bracket_slot(deal)
        owner = None
        if slot is not None:
            owner = _booked(self._cache.orders(venue=self.venue), deal, slot)
            if owner is None:
                owner = self._bound_exit(deal.order)
            if owner is None:
                owner = self._occupant(deal.position_id, slot)
        return owner

    def _bound_exit(self, ticket: int) -> Order | None:
        """The exit order whose bracket the venue executed with the order under a ticket."""
        order = self._indexed_order(ticket)
        if order is not None and _exit_id_of(order) is not None:
            return order
        else:
            return None

    def _executions(self, deals, order: Order) -> list:
        """The deals among `deals` that executed an exit's bracket for it: those of the tickets
        bound to it, but those NT booked to another order of the bracket."""
        orders = self._cache.orders(venue=self.venue)
        slot = _exit_id_of(order).slot
        executions = []
        for deal in deals:
            booked = _booked(orders, deal, slot)
            if self._bound_exit(deal.order) is order and (booked is None or booked is order):
                executions.append(deal)
        return executions

    async def _executed_exit_report(self, order: Order) -> OrderStatusReport:
        """The report of an exit the venue executed: from the bracket it occupied while the bracket
        reports it; else filled when its executions filled it and canceled when they did not, since
        its bracket no longer holds it."""
        report = await self._exit_report(order)
        if report is None:
            exit_id = _exit_id_of(order)
            deals = await self._read(calls.Call.HISTORY_DEALS_GET, position=exit_id.identifier)
            executions = self._executions(deals, order)
            instrument = self._instrument(order.instrument_id.symbol.value)
            filled, avg_px = _execution_fills(executions, instrument)
            if filled >= order.quantity:
                status = OrderStatus.FILLED
            else:
                status = OrderStatus.CANCELED
            report = self._exit_order_report(
                exit_id.identifier,
                exit_id.slot,
                order,
                status,
                max(deal.time_msc for deal in executions) * 1_000_000,
                filled=filled,
                avg_px=avg_px,
            )
        return report

    def _report_ticket(self, command: GenerateOrderStatusReport) -> int | None:
        if command.venue_order_id is not None and command.venue_order_id.value.isdigit():
            return int(command.venue_order_id.value)
        else:
            return self._tickets.get(command.client_order_id)

    def _lookback(self) -> tuple[int, int]:
        """The config's lookback up to now, in epoch seconds."""
        now = self._clock.utc_now()
        since = now - timedelta(minutes=self._config.history_lookback_mins)
        return _epoch_s(since), _epoch_s(now)

    def _window(self, command) -> tuple[int, int]:
        """The history window a report reads, in epoch seconds: the command's bounds, else the
        config's lookback up to now."""
        date_from, date_to = self._lookback()
        if command.start is not None:
            date_from = _epoch_s(command.start)
        if command.end is not None:
            date_to = _epoch_s(command.end)
        return date_from, date_to

    async def _venue_order_by_comment(self, comment: str):
        """This trader's venue order carrying the comment, resting or in the history over the
        lookback; None when neither holds one."""
        for venue_order in await self._read(calls.Call.ORDERS_GET):
            if venue_order.magic == self._magic and venue_order.comment == comment:
                return venue_order
        date_from, date_to = self._lookback()
        for venue_order in await self._read(
            calls.Call.HISTORY_ORDERS_GET, date_from=date_from, date_to=date_to
        ):
            if venue_order.magic == self._magic and venue_order.comment == comment:
                return venue_order
        return None

    async def _order_report(self, venue_order) -> OrderStatusReport:
        """A venue order's report: the report of the exit whose bracket it executed, when it
        executed one, else its own."""
        exit_order = self._bound_exit(venue_order.ticket)
        if exit_order is not None:
            return await self._executed_exit_report(exit_order)
        else:
            return self._venue_order_report(venue_order)

    def _venue_order_report(self, venue_order) -> OrderStatusReport:
        instrument = self._instrument(venue_order.symbol)
        side, order_type = _venue_order_type(venue_order)
        time_in_force = _time_in_force(venue_order)
        price, trigger = _report_prices(venue_order, order_type, instrument)
        if trigger is None:
            trigger_type = TriggerType.NO_TRIGGER
        else:
            trigger_type = TriggerType.DEFAULT
        if time_in_force == TimeInForce.GTD and venue_order.time_expiration != 0:
            expire_time = datetime.fromtimestamp(venue_order.time_expiration, tz=UTC)
        else:
            expire_time = None
        volume_initial = finite_decimal(venue_order.volume_initial, "volume_initial")
        volume_current = finite_decimal(venue_order.volume_current, "volume_current")
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=VenueOrderId(str(venue_order.ticket)),
            order_side=side,
            order_type=order_type,
            time_in_force=time_in_force,
            order_status=_STATUSES[_order_state(venue_order)],
            quantity=instrument.make_qty(volume_initial),
            filled_qty=instrument.make_qty(volume_initial - volume_current),
            report_id=UUID4(),
            ts_accepted=venue_order.time_setup_msc * 1_000_000,
            ts_last=_last_update_ms(venue_order) * 1_000_000,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=self._client_order_id_of(venue_order),
            expire_time=expire_time,
            price=price,
            trigger_price=trigger,
            trigger_type=trigger_type,
            post_only=False,
            reduce_only=False,
        )

    async def _fill_report(self, deal, bracket_order: Order | None) -> FillReport:
        """A deal's fill report under the venue order the deal executed, of the exit order it fills
        when it is a bracket's."""
        instrument = self._instrument(deal.symbol)
        if bracket_order is not None:
            client_order_id = bracket_order.client_order_id
            order_type = bracket_order.order_type
        else:
            client_order_id, order_type = await self._deal_order(deal)
        return FillReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=VenueOrderId(str(deal.order)),
            trade_id=TradeId(str(deal.ticket)),
            order_side=_deal_side(deal),
            last_qty=instrument.make_qty(deal.volume),
            last_px=instrument.make_price(deal.price),
            commission=self._commission(deal),
            liquidity_side=_liquidity_side(order_type),
            report_id=UUID4(),
            ts_event=deal.time_msc * 1_000_000,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=client_order_id,
            venue_position_id=PositionId(str(deal.position_id)),
        )

    def _position_report(self, position) -> PositionStatusReport:
        instrument = self._instrument(position.symbol)
        if position.type == mirror.POSITION_TYPE_BUY:
            side = PositionSide.LONG
        elif position.type == mirror.POSITION_TYPE_SELL:
            side = PositionSide.SHORT
        else:
            raise MT5OrderError(f"position {position.identifier}: type {position.type} is unknown")
        return PositionStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            position_side=side,
            quantity=instrument.make_qty(position.volume),
            report_id=UUID4(),
            ts_last=position.time_update_msc * 1_000_000,
            ts_init=self._clock.timestamp_ns(),
            venue_position_id=PositionId(str(position.identifier)),
        )

    async def _deal_order(self, deal) -> tuple[ClientOrderId | None, OrderType | None]:
        """The client order id and order type behind a deal: NT's indexed order's, else the venue
        order's type with the in-flight NT order its comment digests, if any."""
        order = self._indexed_order(deal.order)
        if order is not None:
            return order.client_order_id, order.order_type
        venue_order = await self._venue_order(deal.order, self._read)
        if venue_order is None:
            return None, None
        else:
            _, order_type = _venue_order_type(venue_order)
            return self._in_flight_by_comment().get(venue_order.comment), order_type

    # ── Identity ──────────────────────────────────────────────────────────────

    def _index(self, ticket: int, client_order_id: ClientOrderId) -> None:
        self._client_order_ids[ticket] = client_order_id
        self._tickets[client_order_id] = ticket

    async def _learn_ticket(self, ticket: int, read) -> None:
        """Indexes a ticket the index lacks when its venue order's comment is the digest of an
        in-flight NT order."""
        if ticket not in self._client_order_ids:
            venue_order = await self._venue_order(ticket, read)
            if venue_order is not None:
                self._index_by_comment(ticket, venue_order.comment)

    def _index_by_comment(self, ticket: int, comment: str) -> None:
        """Indexes a ticket the index lacks when the comment its venue order carries is the digest
        of an in-flight NT order."""
        if ticket not in self._client_order_ids:
            client_order_id = self._in_flight_by_comment().get(comment)
            if client_order_id is not None:
                self._index(ticket, client_order_id)

    def _indexed_order(self, ticket: int) -> Order | None:
        client_order_id = self._client_order_ids.get(ticket)
        if client_order_id is not None:
            return self._cache.order(client_order_id)
        else:
            return None

    def _order_behind(self, venue_order) -> Order | None:
        """NT's order behind a venue order, through the index or the digest its comment carries."""
        client_order_id = self._client_order_id_of(venue_order)
        if client_order_id is not None:
            return self._cache.order(client_order_id)
        else:
            return None

    def _client_order_id_of(self, venue_order) -> ClientOrderId | None:
        """The client order id of a venue order: the index's, else that of the in-flight NT order
        its comment digests."""
        client_order_id = self._client_order_ids.get(venue_order.ticket)
        if client_order_id is not None:
            return client_order_id
        else:
            return self._in_flight_by_comment().get(venue_order.comment)

    def _in_flight_by_comment(self) -> dict[str, ClientOrderId]:
        """NT's open and in-flight orders at this venue, by the comment each carries to it."""
        orders = self._cache.orders_open(venue=self.venue) + self._cache.orders_inflight(
            venue=self.venue
        )
        return {order_comment(order.client_order_id): order.client_order_id for order in orders}

    def _ticket(self, order: Order) -> int | None:
        """The venue ticket of an NT order: its venue order id, else the index's."""
        if order.venue_order_id is not None and order.venue_order_id.value.isdigit():
            return int(order.venue_order_id.value)
        else:
            return self._tickets.get(order.client_order_id)

    # ── Venue reads ───────────────────────────────────────────────────────────

    async def _read(self, call: calls.Call, **arguments: object):
        """A command or report read's result, asked once on the hub session."""
        return (await self._conn.session.request(call, **arguments)).result

    async def _deferring_read(self, call: calls.Call, **arguments: object):
        """A read's result on the hub session, asked again while the hub defers it."""
        return (await self._conn.session.deferring(call, **arguments)).result

    async def _venue_order(self, ticket: int, read):
        """The venue's order under a ticket — resting, else in its history — or None when it holds
        none."""
        resting = await read(calls.Call.ORDERS_GET, ticket=ticket)
        if resting:
            return resting[0]
        historical = await read(calls.Call.HISTORY_ORDERS_GET, ticket=ticket)
        if historical:
            return historical[0]
        else:
            return None

    async def _position(self, identifier: int, symbol: str):
        """The venue's open position under an identifier, at whatever ticket the venue holds it
        under now — a service operation can move a position to a new ticket while its identifier
        stays — or None when it holds none."""
        for position in await self._read(calls.Call.POSITIONS_GET, ticket=identifier):
            if position.identifier == identifier:
                return position
        for position in await self._read(calls.Call.POSITIONS_GET, symbol=symbol):
            if position.identifier == identifier:
                return position
        return None

    async def _held_position(self, identifier: int, symbol: str):
        """The venue's open position under an identifier; raises MT5OrderError for none."""
        position = await self._position(identifier, symbol)
        if position is None:
            raise MT5OrderError(f"the venue holds no position {identifier}")
        return position

    async def _venue_positions(self, instrument_id: InstrumentId | None) -> tuple:
        """The venue's open positions, of the instrument when one is named."""
        if instrument_id is None:
            return await self._read(calls.Call.POSITIONS_GET)
        else:
            return await self._read(calls.Call.POSITIONS_GET, symbol=instrument_id.symbol.value)

    async def _is_fill(self, deal, read) -> bool:
        """Whether a deal is a fill of this trader's: a trade carrying its magic, or a stop-out of a
        position it opened, whatever magic the venue stamps on the stop-out."""
        return _is_trade(deal) and (
            deal.magic == self._magic
            or (_is_stop_out(deal) and await self._opened(deal.position_id, read))
        )

    async def _is_ours(self, venue_order, read) -> bool:
        """Whether a venue order is this trader's: it carries its magic, or it executed the stop-out
        of a position this trader opened, whatever magic the venue stamps on it."""
        return venue_order.magic == self._magic or (
            venue_order.reason == mirror.ORDER_REASON_SO
            and await self._opened(venue_order.position_id, read)
        )

    async def _opened(self, identifier: int, read) -> bool:
        """Whether this trader opened a position: the order the position's identifier is the ticket
        of carries its magic."""
        opening = await self._venue_order(identifier, read)
        return opening is not None and opening.magic == self._magic

    def _instrument(self, symbol: str) -> InstrumentAny:
        """The loaded instrument of a venue symbol; raises MT5InstrumentError for one the provider
        has not loaded."""
        instrument = self._provider.get_instrument(symbol)
        if instrument is None:
            raise MT5InstrumentError(f"{symbol} is not loaded")
        return instrument

    def _commission(self, deal) -> Money:
        """What a deal charged, in the account currency: the venue states a charge negative, so a
        positive commission is a rebate."""
        charge = finite_decimal(deal.commission, "commission") + finite_decimal(deal.fee, "fee")
        return Money(-charge, self.base_currency)


# ─────────────────────────────────────────────────────────────────────────────
# MODULE HELPERS
# ─────────────────────────────────────────────────────────────────────────────

_LOST = "the venue may have acted on it, left to reconciliation"


def _retcode_reason(retcode: int, comment: str) -> str:
    if retcode in _RETCODE_NAMES:
        return f"{_RETCODE_NAMES[retcode]}: {comment}"
    else:
        return f"retcode {retcode}: {comment}"


def _verdict(command: Command, retcode: int) -> SendOutcome:
    """What the venue's verdict on a command proves: done, refused, or — on "no connection" — lost,
    the trade possibly executed."""
    if command in _BRACKET_COMMANDS and retcode in _BRACKET_DONE_RETCODES:
        return SendOutcome.DONE
    elif command not in _BRACKET_COMMANDS and retcode in _DONE_RETCODES:
        return SendOutcome.DONE
    elif retcode == mirror.TRADE_RETCODE_CONNECTION:
        return SendOutcome.LOST
    else:
        return SendOutcome.REFUSED


def _epoch_s(moment: datetime) -> int:
    """A history bound in epoch seconds, as the package reads a datetime."""
    return int(moment.timestamp())


# The venue accepts a pending order bound to a position and ignores the binding: its fill opens a
# new, opposite position.
_BOUND_PENDING = "unsupported: a pending order bound to a position"


def _refusal(order: Order, position_id: PositionId | None) -> str | None:
    """Why the venue cannot hold an order as it is stated, sent against `position_id` when the
    command names one; None when it can."""
    if order.order_type not in _ORDER_TYPES:
        return f"unsupported: order type {order_type_to_str(order.order_type)}"
    elif order.time_in_force not in _TIMES_IN_FORCE_SENT:
        return f"unsupported: time in force {time_in_force_to_str(order.time_in_force)}"
    elif order.is_post_only:
        return "unsupported: post-only"
    elif order.contingency_type != ContingencyType.NO_CONTINGENCY:
        return "unsupported: contingent orders"
    elif order.is_reduce_only:
        return _exit_refusal(order, position_id)
    elif position_id is not None and order.order_type != OrderType.MARKET:
        return _BOUND_PENDING
    else:
        return None


def _exit_refusal(order: Order, position_id: PositionId | None) -> str | None:
    """Why a reduce-only order cannot be its position's exit at the venue — a close, or the stop
    loss or take profit, which never expire — or None when it can."""
    if position_id is None:
        return "unsupported: a reduce-only order naming no position"
    elif not position_id.value.isdigit():
        return f"unsupported: {position_id} is no venue position"
    elif order.order_type == OrderType.STOP_LIMIT:
        return _BOUND_PENDING
    elif order.order_type != OrderType.MARKET and order.time_in_force != TimeInForce.GTC:
        return f"unsupported: an exit's time in force {time_in_force_to_str(order.time_in_force)}"
    else:
        return None


def _market_filling(instrument: InstrumentAny) -> int:
    """The filling a market deal takes: IOC where the symbol allows it, else FOK, else RETURN."""
    allowed = SymbolFilling(instrument.info["filling_mode"])
    if SymbolFilling.IOC in allowed:
        return mirror.ORDER_FILLING_IOC
    elif SymbolFilling.FOK in allowed:
        return mirror.ORDER_FILLING_FOK
    else:
        return mirror.ORDER_FILLING_RETURN


def _pending_prices(order: Order, price: Price | None, trigger: Price | None) -> dict:
    """A pending request's prices: a limit rests at its price, a stop at its trigger, and a
    stop-limit at its trigger with its limit as the stoplimit."""
    if order.order_type == OrderType.LIMIT:
        return {"price": price.as_double()}
    elif order.order_type == OrderType.STOP_MARKET:
        return {"price": trigger.as_double()}
    else:
        return {"price": trigger.as_double(), "stoplimit": price.as_double()}


def _expiry(order: Order) -> dict:
    """A pending request's time in force: a GTD order expires at its UTC second, which the hub
    converts to the broker's clock."""
    if order.time_in_force == TimeInForce.GTD:
        return {
            "type_time": mirror.ORDER_TIME_SPECIFIED,
            "expiration": order.expire_time_ns // 1_000_000_000,
        }
    else:
        return {"type_time": mirror.ORDER_TIME_GTC}


def _stated(value: Price | Quantity | None, current: Price | Quantity | None):
    """The value a modify states, else the order's current one."""
    if value is not None:
        return value
    else:
        return current


def _limit_price(order: Order) -> Price | None:
    if order.has_price:
        return order.price
    else:
        return None


def _trigger_price(order: Order) -> Price | None:
    if order.has_trigger_price:
        return order.trigger_price
    else:
        return None


def _venue_order_id(ticket: int | None) -> VenueOrderId | None:
    if ticket is not None:
        return VenueOrderId(str(ticket))
    else:
        return None


def _in_scope(symbol: str, instrument_id: InstrumentId | None) -> bool:
    return instrument_id is None or instrument_id.symbol.value == symbol


def _of_order(deal, owner: Order | None, named: VenueOrderId | None) -> bool:
    """Whether a deal's fill answers a command naming the venue order `named`: the order the deal
    executed, or the synthetic id of the exit order it fills."""
    return (
        named is None
        or named.value == str(deal.order)
        or (owner is not None and named == _exit_id_of(owner).venue_order_id)
    )


def _commanded(order: Order, command: CancelAllOrders) -> bool:
    """Whether a cancel-all covers an order: the commanding strategy's, of the command's side when
    it names one."""
    return order.strategy_id == command.strategy_id and command.order_side in (
        OrderSide.NO_ORDER_SIDE,
        order.side,
    )


def _exit_id(venue_order_id: VenueOrderId | None) -> _ExitId | None:
    """The synthetic id an exit order's venue order id is; None for a venue ticket or no id."""
    match = None
    if venue_order_id is not None:
        match = _EXIT_ID.fullmatch(venue_order_id.value)
    if match is not None:
        return _ExitId(int(match[1]), Slot(match[2]), int(match[3]))
    else:
        return None


def _exit_id_of(order: Order) -> _ExitId | None:
    """The synthetic id of an exit order — its venue order id, or the one it held until it took the
    ticket of its bracket's execution — or None for any other order."""
    for venue_order_id in (order.venue_order_id, *order.venue_order_ids):
        exit_id = _exit_id(venue_order_id)
        if exit_id is not None:
            return exit_id
    return None


def _exit_slot(order: Order) -> Slot | None:
    """The slot a reduce-only order takes as its position's exit: a stop the stop loss, a limit the
    take profit; None for any other order."""
    if order.is_reduce_only and order.order_type == OrderType.STOP_MARKET:
        return Slot.SL
    elif order.is_reduce_only and order.order_type == OrderType.LIMIT:
        return Slot.TP
    else:
        return None


def _other_slot(slot: Slot) -> Slot:
    if slot == Slot.SL:
        return Slot.TP
    else:
        return Slot.SL


def _exit_level(order: Order) -> Price:
    """The level an exit sets its slot to: a stop's trigger, a target's price."""
    if _exit_slot(order) == Slot.SL:
        return order.trigger_price
    else:
        return order.price


def _bracket_orders(orders: list[Order], identifier: int, slot: Slot) -> dict[int, Order]:
    """The orders among `orders` that have occupied a position's bracket, by generation."""
    found = {}
    for order in orders:
        exit_id = _exit_id_of(order)
        if exit_id is not None and exit_id.identifier == identifier and exit_id.slot == slot:
            found[exit_id.generation] = order
    return found


def _booked(orders: list[Order], deal, slot: Slot) -> Order | None:
    """The order of a deal's position's bracket NT booked the deal's fill to, if any."""
    trade_id = TradeId(str(deal.ticket))
    for order in _bracket_orders(orders, deal.position_id, slot).values():
        if trade_id in order.trade_ids:
            return order
    return None


def _execution_fills(executions, instrument: InstrumentAny) -> tuple[Quantity, Decimal]:
    """The volume a bracket's executions closed, and the average price they closed at."""
    volume = Quantity.zero(instrument.size_precision)
    weighted = Decimal(0)
    for deal in executions:
        closed = instrument.make_qty(deal.volume)
        volume += closed
        weighted += instrument.make_price(deal.price).as_decimal() * closed.as_decimal()
    return volume, weighted / volume.as_decimal()


def _owes_fills(orders: list[Order], deals, slot: Slot) -> bool:
    """Whether a position's bracket executed a deal no order of the bracket has booked yet."""
    for deal in deals:
        if _bracket_slot(deal) == slot and _booked(orders, deal, slot) is None:
            return True
    return False


def _is_trade(deal) -> bool:
    """Whether a deal is a buy or a sell of some volume: a trade into or out of a position. Raises
    MT5OrderError for a deal whose type the package does not name."""
    return _deal_type(deal) in (DealType.BUY, DealType.SELL) and deal.volume > 0


def _is_stop_out(deal) -> bool:
    """Whether a trade is the venue's stop-out of its position; raises MT5OrderError for a trade
    whose entry or reason the package does not name."""
    return _deal_entry(deal) == DealEntry.OUT and _deal_reason(deal) == Reason.SO


def _bracket_slot(deal) -> Slot | None:
    """The bracket a deal executes — a trade out of a position by its stop loss or its take profit —
    or None for any other deal; raises MT5OrderError for a trade whose entry or reason the package
    does not name."""
    slot = None
    if _is_trade(deal) and _deal_entry(deal) == DealEntry.OUT:
        slot = _BRACKET_SLOTS.get(_deal_reason(deal))
    return slot


def _closing_deal(deals):
    """The deal that closed a position: the last of its deals out of it; None when it has none."""
    closing = [deal for deal in deals if _deal_entry(deal) in _CLOSING_ENTRIES]
    return max(closing, key=attrgetter("time_msc", "ticket"), default=None)


def _deal_type(deal) -> DealType:
    if deal.type not in _DEAL_TYPES:
        raise MT5OrderError(f"deal {deal.ticket}: type {deal.type} is unknown")
    return _DEAL_TYPES[deal.type]


def _deal_entry(deal) -> DealEntry:
    if deal.entry not in _DEAL_ENTRIES:
        raise MT5OrderError(f"deal {deal.ticket}: entry {deal.entry} is unknown")
    return _DEAL_ENTRIES[deal.entry]


def _deal_reason(deal) -> Reason:
    if deal.reason not in _DEAL_REASONS:
        raise MT5OrderError(f"deal {deal.ticket}: reason {deal.reason} is unknown")
    return _DEAL_REASONS[deal.reason]


def _level(position, slot: Slot) -> float:
    """The level the venue holds a position's bracket at, 0 when it sets none."""
    if slot == Slot.SL:
        return position.sl
    else:
        return position.tp


def _sltp_request(
    position, slot: Slot, level: Price | None, other: Price | None, magic: int
) -> dict:
    """The request setting a slot of a position's bracket to `level` and the other slot to `other`,
    None clearing either: the venue sets both at once."""
    request = {
        "action": mirror.TRADE_ACTION_SLTP,
        "symbol": position.symbol,
        "position": position.ticket,
        "magic": magic,
    }
    if slot == Slot.SL:
        request["sl"] = _sent_level(level)
        request["tp"] = _sent_level(other)
    else:
        request["sl"] = _sent_level(other)
        request["tp"] = _sent_level(level)
    return request


def _sent_level(level: Price | None) -> float:
    """A bracket level as the request carries it, 0 clearing it."""
    if level is None:
        return 0.0
    else:
        return level.as_double()


def _stated_level(command: ModifyOrder, slot: Slot) -> Price | None:
    """The level a modify states for an exit: a stop's trigger, a target's price."""
    if slot == Slot.SL:
        return command.trigger_price
    else:
        return command.price


def _exit_prices(
    order: Order, slot: Slot, level: Price | None
) -> tuple[Price | None, Price | None]:
    """An exit order's limit price and trigger: a stop triggers and a target rests at `level`, else
    at the order's own."""
    if slot == Slot.SL:
        return None, _stated(level, order.trigger_price)
    else:
        return _stated(level, order.price), None


def _standing_status(order: Order) -> OrderStatus:
    """The status of an exit whose bracket the venue still holds: partly filled once its bracket has
    executed some of the position."""
    if order.filled_qty > 0:
        return OrderStatus.PARTIALLY_FILLED
    else:
        return OrderStatus.ACCEPTED


def _deal_side(deal) -> OrderSide:
    if _deal_type(deal) == DealType.BUY:
        return OrderSide.BUY
    else:
        return OrderSide.SELL


def _liquidity_side(order_type: OrderType | None) -> LiquiditySide:
    """A resting limit's fill makes liquidity; a market or stop order's takes it."""
    if order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT):
        return LiquiditySide.MAKER
    elif order_type in (OrderType.MARKET, OrderType.STOP_MARKET):
        return LiquiditySide.TAKER
    else:
        return LiquiditySide.NO_LIQUIDITY_SIDE


def _order_state(venue_order) -> OrderState:
    if venue_order.state not in _ORDER_STATES:
        raise MT5OrderError(f"order {venue_order.ticket}: state {venue_order.state} is unknown")
    return _ORDER_STATES[venue_order.state]


def _venue_order_type(venue_order) -> tuple[OrderSide, OrderType]:
    if venue_order.type not in _VENUE_ORDER_TYPES:
        raise MT5OrderError(f"order {venue_order.ticket}: type {venue_order.type} is not reported")
    return _VENUE_ORDER_TYPES[venue_order.type]


def _time_in_force(venue_order) -> TimeInForce:
    if venue_order.type_time not in _TIMES_IN_FORCE:
        raise MT5OrderError(
            f"order {venue_order.ticket}: time in force {venue_order.type_time} is unknown"
        )
    return _TIMES_IN_FORCE[venue_order.type_time]


def _report_prices(
    venue_order, order_type: OrderType, instrument: InstrumentAny
) -> tuple[Price | None, Price | None]:
    """A venue order's limit price and trigger: its open price is a limit's price and a stop's
    trigger, and a stop-limit carries its limit in its stoplimit price."""
    if order_type == OrderType.LIMIT:
        return instrument.make_price(venue_order.price_open), None
    elif order_type == OrderType.STOP_MARKET:
        return None, instrument.make_price(venue_order.price_open)
    elif order_type == OrderType.STOP_LIMIT:
        return (
            instrument.make_price(venue_order.price_stoplimit),
            instrument.make_price(venue_order.price_open),
        )
    else:
        return None, None


def _last_update_ms(venue_order) -> int:
    """When the venue last changed an order: when it ended, else when it was set up."""
    if venue_order.time_done_msc != 0:
        return venue_order.time_done_msc
    else:
        return venue_order.time_setup_msc
