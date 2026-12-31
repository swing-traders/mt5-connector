"""The NT execution client for an MT5 hedging account: one trader's orders and position exits at the
venue, the order events the venue confirms, and the reports NT's reconciliation reads.

The client keeps no order state of its own: every level, generation, occupant and ticket it states
or derives is read from NT's cache when a command or a transaction is handled, and the venue's
verdict on a request names its order through the execution EA's record of the request or MT5's echo
of it. Beside its connection it keeps only what overrides no truth and no restart needs:

- the deals already seen, the tickets of the orders whose end it emitted, and the tickets no NT
  order explains, logged once each: MT5 delivers some transactions more than once;
- the handling of each pushed transaction still reading the venue;
- the stops and targets whose request it has sent while NT's cache still shows them initialized:
  NT applies their submission from its event queue, after the request has gone; lost at a restart,
  a request then states less than is in flight, which the EA refuses and the position layer places
  again;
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
from enum import StrEnum
from hashlib import sha256
from itertools import batched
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
from mt5connector.wire.push_wire import (
    BracketKind,
    CommandKind,
    CommandSide,
    CommandSlot,
    Stream,
    Subscription,
    TransactionType,
)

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
    """What the terminal's answer to one venue action of a command proves."""

    outcome: SendOutcome
    reason: str
    result: binary.CommandResult | None = None


@dataclass(frozen=True)
class _Commanded:
    """What a command does to one order, as the command in hand or the venue's verdict on its
    request states it."""

    command: Command
    order: Order
    slot: Slot | None = None
    identifier: int | None = None
    level: Price | None = None
    quantity: Quantity | None = None
    ticket: int | None = None
    price: Price | None = None
    trigger: Price | None = None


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
_COMMAND_KINDS = {
    OrderType.MARKET: CommandKind.MARKET,
    OrderType.LIMIT: CommandKind.LIMIT,
    OrderType.STOP_MARKET: CommandKind.STOP,
    OrderType.STOP_LIMIT: CommandKind.STOP_LIMIT,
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
# The answers to a command whose request went out, and those to one that never reached the venue.
_LOST_ANSWERS = (ResponseLost, ProtocolError, HubTimeout, EaGone)
_UNSENT_ANSWERS = (EaError, Overflow, NotReady, Syncing, NotSent, NotServed, NoPublisher)
# A deals recovery is a read: one answered later is dropped, and its consumer asks again.
_RECOVERY_DEADLINE_S = calls.READ_DEADLINE_S + SESSION_MARGIN_S
# The recovery reads a client has in flight at once: each holds one of its connection's pending
# slots on the hub, which its orders and fill reads share.
_RECOVERIES_IN_FLIGHT = 2
# The account EA serves one read per timer pass, and deadlines run while the reads queue.
_FILL_REPORTS_IN_FLIGHT = 32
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
# The exit states that hold or may hold their slot at the venue: NT caches an order before it hands
# it over, and a pending cancel's request clears the slot.
_LIVE_EXIT_STATUSES = frozenset(
    {
        OrderStatus.SUBMITTED,
        OrderStatus.ACCEPTED,
        OrderStatus.PARTIALLY_FILLED,
        OrderStatus.PENDING_UPDATE,
    }
)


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
        self._seen_deals: set[int] = set()
        self._ended: set[int] = set()
        self._unresolved: set[int] = set()
        self._handlers: set[asyncio.Task] = set()
        self._recovering: set[asyncio.Task] = set()
        self._sent_exits: set[ClientOrderId] = set()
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
        transaction and forgets the transactions it saw. The shared session stays connected, and
        the commands the terminal sent stay in it, for the verdicts asked at the next connect.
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
            self._on_transaction(frame)
        else:
            raise ValueError(f"a {type(frame).__name__} frame on the execution channel")

    def _on_transaction(self, frame: binary.TradeTransaction) -> None:
        """A deal the venue added fills its order, an order the venue deleted or moved to its
        history ends, and the verdict on a request of this trader's is applied to the order it
        answers; no other transaction carries an event."""
        kind = TransactionType(frame.transaction["type"])
        if kind == TransactionType.DEAL_ADD:
            self._on_deal_added(frame.transaction["deal"])
        elif kind in (TransactionType.ORDER_DELETE, TransactionType.HISTORY_ADD):
            self._on_order_left(frame.transaction["order"])
        elif kind == TransactionType.REQUEST and frame.request["magic"] == self._magic:
            self._on_request(frame)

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

    def _on_request(self, frame: binary.TradeTransaction) -> None:
        """Applies the venue's verdict on a request of this trader's to the order it answers: a
        bracket's through the execution EA's record of the request, a modify's or removal's through
        the ticket it names, and a placement's through the order comment it carries. A verdict
        naming no order of NT's emits nothing."""
        action = frame.request["action"]
        commanded = None
        if action == mirror.TRADE_ACTION_SLTP:
            commanded = self._recorded_bracket(frame.request, frame.record)
        elif action in (mirror.TRADE_ACTION_MODIFY, mirror.TRADE_ACTION_REMOVE):
            commanded = self._ticketed(frame.request)
        else:
            commanded = self._commented(frame.request)
        if commanded is not None:
            self._settle(commanded, frame.result)

    def _recorded_bracket(self, request: dict, record: dict) -> _Commanded | None:
        """The bracket command the execution EA's record of a request names: the exit by its
        position, slot and generation, what it did, and an amend's volume and level. None for a
        request the EA holds no record of, which is left to the reports; raises MT5OrderError for a
        record naming an exit NT does not hold."""
        if record["position"] == 0:
            self._log.info(
                f"bracket verdict on request of position {request['position']}: no record at the "
                "EA, left to reconciliation"
            )
            return None
        identifier = record["position"]
        if CommandSlot(record["slot"]) == CommandSlot.SL:
            slot = Slot.SL
        else:
            slot = Slot.TP
        order = self._exit_of(identifier, slot, record["generation"])
        kind = BracketKind(record["kind"])
        if kind == BracketKind.SET:
            return _Commanded(Command.BRACKET, order, slot=slot, identifier=identifier)
        elif kind == BracketKind.AMEND:
            instrument = self._instrument(order.instrument_id.symbol.value)
            quantity = None
            if record["volume"] != 0:
                quantity = instrument.make_qty(record["volume"])
            if slot == Slot.SL:
                level = instrument.make_price(request["sl"])
            else:
                level = instrument.make_price(request["tp"])
            return _Commanded(
                Command.AMEND,
                order,
                slot=slot,
                identifier=identifier,
                level=level,
                quantity=quantity,
            )
        else:
            return _Commanded(Command.CLEAR, order, slot=slot, identifier=identifier)

    def _exit_of(self, identifier: int, slot: Slot, generation: int) -> Order:
        """NT's exit of a position's slot by its generation: a placed exit's place among the slot's
        exits NT created, or the order NT created from the slot's report under generation 0. Raises
        MT5OrderError for one NT does not hold."""
        order = None
        if generation >= 1:
            exits = self._exits(identifier, slot)
            if generation <= len(exits):
                order = exits[generation - 1]
        else:
            client_order_id = self._cache.client_order_id(
                _ExitId(identifier, slot, generation).venue_order_id
            )
            if client_order_id is not None:
                order = self._cache.order(client_order_id)
        if order is None:
            raise MT5OrderError(
                f"the EA's record names {_ExitId(identifier, slot, generation).venue_order_id}, "
                "which NT does not hold"
            )
        return order

    def _ticketed(self, request: dict) -> _Commanded | None:
        """The modify or removal of the NT order under the ticket a request names, a modify at the
        prices the request lays out for the order's type."""
        ticket = request["order"]
        order = self._order_of_ticket(ticket)
        if order is None:
            return None
        elif request["action"] == mirror.TRADE_ACTION_REMOVE:
            return _Commanded(Command.REMOVE, order, ticket=ticket)
        else:
            instrument = self._instrument(order.instrument_id.symbol.value)
            price, trigger = _requested_prices(request, order.order_type, instrument)
            return _Commanded(Command.MODIFY, order, ticket=ticket, price=price, trigger=trigger)

    def _commented(self, request: dict) -> _Commanded | None:
        """The placement of NT's order whose digest a request's comment carries, whatever state NT
        holds it in: its fill or end can come before the verdict."""
        for order in self._cache.orders(venue=self.venue):
            if order_comment(order.client_order_id) == request["comment"]:
                return _Commanded(Command.PLACE, order)
        return None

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
            order = await self._order_of_execution(deal.order, self._deferring_read)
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
        then as its venue order id: NT applies a fill only under that id."""
        self._cache.add_venue_order_id(order.client_order_id, execution, overwrite=True)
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
        """Ends the NT order behind a venue order its history ended other than filled, through NT's
        order under its ticket or the in-flight one whose digest its comment carries, unless NT has
        closed it already. One matching no NT order is logged once."""
        state = _order_state(venue_order)
        if state in _ENDS:
            order = self._order_of_ticket(venue_order.ticket)
            if order is None:
                order = self._in_flight_order(venue_order.comment)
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
        """Sends an order as a submit intent, and a reduce-only one as an exit of the position the
        command names; a shape the order intents cannot express is refused with no request."""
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
        """Sends the submit intent placing an order: a market deal the execution EA prices at the
        send, or a pending order resting at its price, its trigger, or both."""
        try:
            self._conn.ensure_connected()
            instrument = self._instrument(order.instrument_id.symbol.value)
        except (MT5ConnectionError, MT5InstrumentError) as exc:
            self._reject(order, f"not sent: {exc}")
        else:
            intent = {
                "symbol": instrument.raw_symbol.value,
                "magic": self._magic,
                "comment": order_comment(order.client_order_id),
                "side": _command_side(order),
                "kind": _COMMAND_KINDS[order.order_type],
                "volume": order.quantity.as_double(),
                "price": _sent_price(_limit_price(order)),
                "trigger": _sent_price(_trigger_price(order)),
                "expiry": _expiry(order),
                "deviation": self._config.deviation_points,
            }
            await self._command([_Commanded(Command.PLACE, order)], calls.Call.SUBMIT, intent)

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
        """Sends the close intent dealing the order's quantity out of the position its identifier
        names, whatever brackets stand."""
        try:
            self._conn.ensure_connected()
            instrument = self._instrument(order.instrument_id.symbol.value)
        except (MT5ConnectionError, MT5InstrumentError) as exc:
            self._reject(order, f"not sent: {exc}")
        else:
            intent = {
                "symbol": instrument.raw_symbol.value,
                "magic": self._magic,
                "comment": order_comment(order.client_order_id),
                "position": identifier,
                "side": _command_side(order),
                "volume": order.quantity.as_double(),
                "deviation": self._config.deviation_points,
            }
            await self._command([_Commanded(Command.PLACE, order)], calls.Call.CLOSE, intent)

    async def _place_bracket(self, order: Order, identifier: int, slot: Slot, level: Price) -> None:
        self._forget_submitted_exits()
        generation = self._exits(identifier, slot).index(order) + 1
        commanded = _Commanded(
            Command.BRACKET, order, slot=slot, identifier=identifier, level=level
        )
        await self._bracket_command(commanded, generation, self._expected(commanded))

    async def _bracket_command(
        self, commanded: _Commanded, generation: int, expected: dict[Slot, Price | None]
    ) -> None:
        """Sends a bracket command as the bracket intent of the exit it addresses: the pair the
        position is expected to hold, and that pair with the command's slot set to its level, None
        clearing it."""
        try:
            self._conn.ensure_connected()
        except MT5ConnectionError as exc:
            self._rejected(commanded, f"not sent: {exc}")
        else:
            sets = expected | {commanded.slot: commanded.level}
            if commanded.command == Command.BRACKET:
                kind = BracketKind.SET
            elif commanded.command == Command.AMEND:
                kind = BracketKind.AMEND
            else:
                kind = BracketKind.CLEAR
            volume = 0.0
            if commanded.quantity is not None:
                volume = commanded.quantity.as_double()
            intent = {
                "symbol": commanded.order.instrument_id.symbol.value,
                "magic": self._magic,
                "position": commanded.identifier,
                "slot": _command_slot(commanded.slot),
                "generation": generation,
                "sl": _sent_price(sets[Slot.SL]),
                "tp": _sent_price(sets[Slot.TP]),
                "expected_sl": _sent_price(expected[Slot.SL]),
                "expected_tp": _sent_price(expected[Slot.TP]),
                "kind": kind,
                "volume": volume,
            }
            # Noted in the step that hands the request to the send, so no other request's
            # expectation is read between the two.
            if commanded.command == Command.BRACKET:
                self._sent_exits.add(commanded.order.client_order_id)
            await self._command([commanded], calls.Call.BRACKET, intent)

    def _expected(self, commanded: _Commanded) -> dict[Slot, Price | None]:
        """The level NT's cache says the venue holds in each slot of the commanded exit's position:
        the other slot's newest live exit's; in the commanded slot, a placement's newest live exit
        before it, the one it displaces, and an amend's or clear's own exit, which occupies it at
        the level the cache last learned. None where no exit stands. An exit stands while live, or
        while the cache shows it initialized after this client sent its request."""
        expected = {}
        for slot in (Slot.SL, Slot.TP):
            standing = None
            if slot != commanded.slot or commanded.command == Command.BRACKET:
                live = [
                    order
                    for order in self._bracket_exits(commanded.identifier, slot)
                    if order is not commanded.order
                    and (
                        order.status in _LIVE_EXIT_STATUSES
                        or (
                            order.status == OrderStatus.INITIALIZED
                            and order.client_order_id in self._sent_exits
                        )
                    )
                ]
                if live:
                    standing = live[-1]
            else:
                standing = commanded.order
            if standing is None:
                expected[slot] = None
            else:
                expected[slot] = _exit_level(standing)
        return expected

    async def _modify_exit(self, order: Order, exit_id: _ExitId, command: ModifyOrder) -> None:
        """Moves the bracket an exit occupies to the level the modify states, or sets it again at
        its level for a quantity alone: the bracket has no volume, and the venue's "no changes"
        confirms the quantity the modify states."""
        self._forget_submitted_exits()
        refusal = self._not_occupying(order, exit_id)
        if refusal is not None:
            self._modify_rejected(order, order.venue_order_id, refusal)
        else:
            commanded = _Commanded(
                Command.AMEND,
                order,
                slot=exit_id.slot,
                identifier=exit_id.identifier,
                quantity=command.quantity,
                level=_stated(_stated_level(command, exit_id.slot), _exit_level(order)),
            )
            await self._bracket_command(commanded, exit_id.generation, self._expected(commanded))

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
        self._forget_submitted_exits()
        refusal = self._not_occupying(order, exit_id)
        if refusal is not None:
            self._cancel_rejected(order, order.venue_order_id, refusal)
        else:
            commanded = _Commanded(
                Command.CLEAR, order, slot=exit_id.slot, identifier=exit_id.identifier
            )
            await self._bracket_command(commanded, exit_id.generation, self._expected(commanded))

    def _forget_submitted_exits(self) -> None:
        """Forgets each sent exit NT's cache shows past initialized, or no longer holds."""
        for client_order_id in list(self._sent_exits):
            order = self._cache.order(client_order_id)
            if order is None or order.status != OrderStatus.INITIALIZED:
                self._sent_exits.discard(client_order_id)

    def _not_occupying(self, order: Order, exit_id: _ExitId) -> str | None:
        """None while an exit order occupies its position's bracket for a cancel or modify; else why
        it does not: the state NT closed it in, or the later exit that took its place."""
        if order.is_closed:
            return f"the order is {order.status_string()}"
        else:
            occupant = self._commanded_occupant(exit_id.identifier, exit_id.slot)
            if occupant.client_order_id != order.client_order_id:
                return f"{self._exit_id_for(occupant).venue_order_id} took its place"
            else:
                return None

    def _commanded_occupant(self, identifier: int, slot: Slot) -> Order:
        """The exit a cancel or modify finds occupying a position's bracket: the newest submitted
        and not closed, in flight or pending a modify or cancel; one NT holds unsubmitted has taken
        no one's place."""
        standing = [
            order
            for order in self._bracket_exits(identifier, slot)
            if order.status != OrderStatus.INITIALIZED and not order.is_closed
        ]
        return standing[-1]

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
            for order in self._cache.orders(venue=self.venue)
            if self._cache.position_id(order.client_order_id) == PositionId(str(identifier))
            and _exit_slot(order) == slot
        ]
        return sorted(exits, key=lambda order: (order.ts_init, order.client_order_id.value))

    def _bracket_exits(self, identifier: int, slot: Slot) -> list[Order]:
        """Every order NT holds or held in a slot of a position's bracket, by generation: its exits
        sent against the position, and an order NT created from the slot's report, whose generation
        is 0."""
        orders = {order.client_order_id: order for order in self._exits(identifier, slot)}
        for order in _bracket_orders(
            self._cache.orders(venue=self.venue), identifier, slot
        ).values():
            orders.setdefault(order.client_order_id, order)
        return sorted(orders.values(), key=lambda order: self._exit_id_for(order).generation)

    def _exit_id_for(self, order: Order) -> _ExitId | None:
        """An exit's synthetic id: the one it holds or held as its venue order id, else its place
        among the exits sent against its position in its slot; None for any other order."""
        exit_id = _exit_id_of(order)
        slot = _exit_slot(order)
        position_id = self._cache.position_id(order.client_order_id)
        if exit_id is None and slot is not None and position_id is not None:
            if position_id.value.isdigit():
                identifier = int(position_id.value)
                generation = self._exits(identifier, slot).index(order) + 1
                exit_id = _ExitId(identifier, slot, generation)
        return exit_id

    def _displaced(self, order: Order, identifier: int, slot: Slot) -> list[Order]:
        """The exits a placement took its bracket from: every one standing before it in its slot."""
        exits = self._bracket_exits(identifier, slot)
        return [
            earlier
            for earlier in exits[: exits.index(order)]
            if earlier.status != OrderStatus.INITIALIZED and not earlier.is_closed
        ]

    # ── Modify ────────────────────────────────────────────────────────────────

    async def _modify_order(self, command: ModifyOrder) -> None:
        """Moves a pending order's prices at the venue, which cannot change an order's quantity, and
        an exit's level in its position's bracket."""
        order = self._cache.order(command.client_order_id)
        exit_id = self._exit_id_for(order)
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
        """Sends the modify intent moving the order under the ticket to the prices the modify
        states, its kind laying them out at the venue."""
        try:
            self._conn.ensure_connected()
        except MT5ConnectionError as exc:
            self._modify_rejected(order, _venue_order_id(ticket), f"not sent: {exc}")
        else:
            price = _stated(command.price, _limit_price(order))
            trigger = _stated(command.trigger_price, _trigger_price(order))
            intent = {
                "symbol": order.instrument_id.symbol.value,
                "magic": self._magic,
                "ticket": ticket,
                "kind": _COMMAND_KINDS[order.order_type],
                "price": _sent_price(price),
                "trigger": _sent_price(trigger),
                "expiry": _expiry(order),
            }
            commanded = _Commanded(
                Command.MODIFY, order, ticket=ticket, price=price, trigger=trigger
            )
            await self._command([commanded], calls.Call.MODIFY, intent)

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
        order = self._cache.order(command.client_order_id)
        exit_id = self._exit_id_for(order)
        if exit_id is not None:
            await self._cancel_exit(order, exit_id)
        else:
            await self._remove([order])

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        """Removes the commanding strategy's pending orders on the instrument that NT holds open, of
        the command's side when it names one; the other strategies' orders under the trader stay.
        The venue holds no strategy, so NT's cache names the tickets."""
        await self._remove(
            [
                order
                for order in self._cache.orders_open(venue=self.venue)
                if order.instrument_id == command.instrument_id
                and order.order_type in _PENDING_ORDER_TYPES
                and not order.is_reduce_only
                and _commanded(order, command)
            ]
        )

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        """Removes the pending orders the batch names in one cancel intent; a batch naming an exit
        is refused whole, an exit's cancel being a bracket intent of its own."""
        orders = [self._cache.order(cancel.client_order_id) for cancel in command.cancels]
        if any(_exit_slot(order) is not None for order in orders):
            for order in orders:
                self._cancel_rejected(
                    order, order.venue_order_id, "unsupported: a batch cancel naming an exit"
                )
        else:
            await self._remove(orders)

    async def _remove(self, orders: list[Order]) -> None:
        """Sends one cancel intent naming each order's ticket, a pending command per ticket; an
        order with no known ticket is refused with no request."""
        named = []
        for order in orders:
            ticket = self._ticket(order)
            if ticket is None:
                self._cancel_rejected(order, None, "no venue order is known for it")
            else:
                named.append((order, ticket))
        if named:
            try:
                self._conn.ensure_connected()
            except MT5ConnectionError as exc:
                for order, ticket in named:
                    self._cancel_rejected(order, _venue_order_id(ticket), f"not sent: {exc}")
            else:
                intent = {
                    "symbol": named[0][0].instrument_id.symbol.value,
                    "magic": self._magic,
                    "tickets": tuple(ticket for _, ticket in named),
                }
                commanded = [
                    _Commanded(Command.REMOVE, order, ticket=ticket) for order, ticket in named
                ]
                await self._command(commanded, calls.Call.CANCEL, intent)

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

    # ── Commands ──────────────────────────────────────────────────────────────

    async def _command(self, commanded: list[_Commanded], call: calls.Call, intent: dict) -> None:
        """Sends a command's intent and takes the answer's row for each venue action it takes: a
        row sent emits nothing, its verdict naming its order; a bracket's "no changes" is done, one
        refused or never sent is rejected, and one whose answer was lost emits nothing, left to NT's
        in-flight check."""
        outcomes = await self._sent(commanded, call, intent)
        for action, sent in zip(commanded, outcomes, strict=True):
            if sent.outcome == SendOutcome.DONE:
                self._done(action, sent.result.result["order"])
            elif sent.outcome == SendOutcome.REFUSED:
                self._rejected(action, sent.reason)
                self._account_owed = True
            elif sent.outcome == SendOutcome.NOT_SENT:
                self._rejected(action, sent.reason)
            elif sent.outcome == SendOutcome.LOST:
                self._log.warning(
                    f"{action.order.client_order_id!r} {action.command}: {sent.reason}; {_LOST}"
                )

    def _settle(self, commanded: _Commanded, result: dict) -> None:
        """Emits what the venue's verdict on a command proves: what the command did, its refusal, or
        nothing for a verdict that proves neither. A verdict on an order NT holds closed, or a
        refusal of a placement NT no longer holds submitted, emits nothing: its fill, end or
        acceptance came first."""
        outcome = _verdict(commanded.command, result["retcode"])
        reason = _retcode_reason(result["retcode"], result["comment"])
        order = commanded.order
        if (
            outcome == SendOutcome.DONE
            and order.is_closed
            and commanded.command not in (Command.PLACE, Command.BRACKET)
        ):
            self._log.debug(
                f"{order.client_order_id!r}: its verdict found it {order.status_string()}"
            )
        elif outcome == SendOutcome.DONE:
            self._done(commanded, result["order"])
        elif outcome == SendOutcome.LOST:
            self._log.warning(f"{order.client_order_id!r} {commanded.command}: {reason}; {_LOST}")
        elif order.is_closed or (
            commanded.command in (Command.PLACE, Command.BRACKET)
            and order.status != OrderStatus.SUBMITTED
        ):
            self._log.debug(
                f"{order.client_order_id!r}: its refusal found it {order.status_string()}"
            )
        else:
            self._rejected(commanded, reason)
            self._handle(self._refresh_account())

    def _done(self, commanded: _Commanded, ticket: int) -> None:
        """Emits what a command the venue completed did, and reports the account after it;
        `ticket` is the order a placement placed. A placement NT holds otherwise than submitted
        emits nothing and owes no report."""
        ts_event = self._clock.timestamp_ns()
        order = commanded.order
        emitted = True
        if commanded.command == Command.PLACE:
            emitted = self._accepted(order, VenueOrderId(str(ticket)), ts_event)
        elif commanded.command == Command.BRACKET:
            emitted = self._accepted(order, self._exit_id_for(order).venue_order_id, ts_event)
            # The venue holds one bracket of each kind: setting it took the place of the last.
            for displaced in self._displaced(order, commanded.identifier, commanded.slot):
                emitted = True
                self.generate_order_canceled(
                    displaced.strategy_id,
                    displaced.instrument_id,
                    displaced.client_order_id,
                    displaced.venue_order_id,
                    ts_event,
                )
        elif commanded.command == Command.AMEND:
            self._exit_updated(order, commanded.slot, commanded.quantity, commanded.level)
        elif commanded.command == Command.CLEAR:
            self.generate_order_canceled(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                order.venue_order_id,
                ts_event,
            )
        elif commanded.command == Command.MODIFY:
            self.generate_order_updated(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                VenueOrderId(str(commanded.ticket)),
                order.quantity,
                commanded.price,
                commanded.trigger,
                ts_event,
            )
        elif commanded.ticket in self._ended:
            # Its ORDER_DELETE and HISTORY_ADD come before or after the verdict; the end is emitted
            # once.
            emitted = False
        else:
            self._ended.add(commanded.ticket)
            self.generate_order_canceled(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                VenueOrderId(str(commanded.ticket)),
                ts_event,
            )
        if emitted:
            self._handle(self._refresh_account())

    def _accepted(self, order: Order, venue_order_id: VenueOrderId, ts_event: int) -> bool:
        """Accepts an order the venue placed while NT holds it submitted, answering whether it did;
        NT holding it otherwise has applied its acceptance, fill or end already, which can come
        before the verdict."""
        if order.status == OrderStatus.SUBMITTED:
            self.generate_order_accepted(
                order.strategy_id,
                order.instrument_id,
                order.client_order_id,
                venue_order_id,
                ts_event,
            )
            return True
        else:
            self._log.debug(
                f"{order.client_order_id!r}: its verdict found it {order.status_string()} already"
            )
            return False

    def _rejected(self, commanded: _Commanded, reason: str) -> None:
        """Rejects a command as the event of its kind: the order's, its modify's or its cancel's."""
        order = commanded.order
        if commanded.command in (Command.PLACE, Command.BRACKET):
            self._reject(order, reason)
        elif commanded.command == Command.AMEND:
            self._modify_rejected(order, order.venue_order_id, reason)
        elif commanded.command == Command.MODIFY:
            self._modify_rejected(order, VenueOrderId(str(commanded.ticket)), reason)
        elif commanded.command == Command.CLEAR:
            self._cancel_rejected(order, order.venue_order_id, reason)
        else:
            self._cancel_rejected(order, VenueOrderId(str(commanded.ticket)), reason)

    async def _sent(
        self, commanded: list[_Commanded], call: calls.Call, intent: dict
    ) -> list[_Sent]:
        """Sends an intent on the hub session and classifies what each row of the answer proves, a
        row per venue action in order; the same for every action when no rows came. Raises
        MT5OrderError for an answer of another row count, and RuntimeError on a session not
        connected."""
        try:
            answered = await self._conn.session.request(call, **intent)
        except _LOST_ANSWERS as exc:
            return [_Sent(SendOutcome.LOST, str(exc)) for _ in commanded]
        except _UNSENT_ANSWERS as exc:
            return [_Sent(SendOutcome.NOT_SENT, f"not sent: {exc}") for _ in commanded]
        else:
            if len(answered.result) != len(commanded):
                raise MT5OrderError(
                    f"{call.name.lower()}: {len(answered.result)} rows answer "
                    f"{len(commanded)} venue actions"
                )
            return [
                _row_sent(action.command, row)
                for action, row in zip(commanded, answered.result, strict=True)
            ]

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
        pending = False
        if exit_order is not None:
            exit_report, pending = await self._exit_state(exit_order)
        if pending:
            return None
        elif exit_report is not None:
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
        exit_reports = {}
        unknown = []
        for report in await self._exit_reports(command.instrument_id):
            if report.client_order_id is None:
                unknown.append(report)
            else:
                exit_reports[report.client_order_id] = report
        missing = [
            exit_order
            for client_order_id, exit_order in executed.items()
            if client_order_id not in exit_reports
        ]
        completed = await _fan_out(*(self._executed_exit_report(order) for order in missing))
        exit_reports.update(
            (order.client_order_id, report)
            for order, report in zip(missing, completed, strict=True)
            if report is not None
        )
        for report in (*exit_reports.values(), *unknown):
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
        reports = []
        for batch in batched(ordered, _FILL_REPORTS_IN_FLIGHT, strict=False):
            reports.extend(await _fan_out(*(report(deal) for deal in batch)))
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
        indexes it under, or the synthetic id it holds, held or takes from its place in its slot."""
        client_order_id = command.client_order_id
        if client_order_id is None:
            client_order_id = self._cache.client_order_id(command.venue_order_id)
        exit_id = _exit_id(command.venue_order_id)
        order = None
        if client_order_id is not None:
            order = self._cache.order(client_order_id)
        elif exit_id is not None:
            for exit_order in self._bracket_exits(exit_id.identifier, exit_id.slot):
                if self._exit_id_for(exit_order) == exit_id:
                    order = exit_order
        if order is not None and self._exit_id_for(order) is not None:
            return order
        else:
            return None

    async def _exit_state(self, order: Order) -> tuple[OrderStatusReport | None, bool]:
        """An exit order's report from the bracket it occupied, None when the venue knows nothing
        of its position; and whether the execution EA holds a request of it the position does not
        show yet, which leaves nothing to report."""
        exit_id = self._exit_id_for(order)
        holdings = await self._holdings(order.instrument_id.symbol.value)
        holding = holdings.get(exit_id.identifier)
        pending = holding is not None and any(
            entry.slot == _command_slot(exit_id.slot) and entry.generation == exit_id.generation
            for entry in holding.entries
        )
        reports = await self._bracket_reports(exit_id.identifier, exit_id.slot, holding)
        found = None
        for report in reports:
            if report.client_order_id == order.client_order_id:
                found = report
        return found, pending

    async def _exit_reports(self, instrument_id: InstrumentId | None) -> list[OrderStatusReport]:
        """The exits NT holds not closed, each reported from the bracket it occupies, and each level
        a position of this trader's holds that no exit of NT's explains."""
        brackets = set()
        symbols = set()
        for order in self._cache.orders(venue=self.venue, instrument_id=instrument_id):
            exit_id = self._exit_id_for(order)
            if exit_id is not None and not order.is_closed:
                brackets.add((exit_id.identifier, exit_id.slot))
                symbols.add(order.instrument_id.symbol.value)
        for position in await self._venue_positions(instrument_id):
            if position.magic == self._magic:
                symbols.add(position.symbol)
        holdings = {}
        for read in await _fan_out(*(self._holdings(symbol) for symbol in sorted(symbols))):
            holdings |= read
        for identifier, holding in holdings.items():
            if holding.magic == self._magic:
                for slot in (Slot.SL, Slot.TP):
                    if _level(holding, slot) != 0:
                        brackets.add((identifier, slot))
        reports = []
        reads = []
        for identifier, slot in sorted(brackets):
            holding = holdings.get(identifier)
            if holding is not None and self._provider.get_instrument(holding.symbol) is None:
                self._log.debug(
                    f"Skipping bracket report for instrument not loaded: {holding.symbol}"
                )
                continue
            reads.append(self._bracket_reports(identifier, slot, holding))
        for bracket in await _fan_out(*reads):
            reports += bracket
        return reports

    async def _bracket_reports(
        self, identifier: int, slot: Slot, holding
    ) -> list[OrderStatusReport]:
        """Reports the exit orders of one bracket of a position from what the venue holds for it,
        open or closed; a position the venue knows nothing of reports nothing."""
        exits = self._bracket_exits(identifier, slot)
        deals = ()
        if holding is None:
            deals = await self._read(calls.Call.HISTORY_DEALS_GET, position=identifier)
        closing = _closing_deal(deals)
        if holding is not None:
            return self._open_bracket_reports(identifier, slot, exits, holding)
        elif closing is not None:
            return self._closed_bracket_reports(identifier, slot, exits, deals, closing)
        else:
            return []

    def _open_bracket_reports(
        self, identifier: int, slot: Slot, exits: list[Order], holding
    ) -> list[OrderStatusReport]:
        """An open position's bracket. An exit whose request the execution EA holds unread by the
        position is not reported yet; of the others, the newest occupies the slot at the venue's
        level while the venue sets it, any before it was displaced, and with the slot empty one
        submitted was rejected and one accepted canceled. A level no exit of NT's explains is
        reported as an order NT does not know."""
        held = [order for order in exits if not order.is_closed]
        requested = {
            entry.generation for entry in holding.entries if entry.slot == _command_slot(slot)
        }
        settled = [order for order in held if self._exit_id_for(order).generation not in requested]
        level = _level(holding, slot)
        ts_last = self._clock.timestamp_ns()
        reports = []
        if level != 0 and not settled:
            reports.append(self._unknown_exit_report(identifier, slot, holding, ts_last))
        for order in settled:
            if level != 0 and order is settled[-1]:
                standing = self._instrument(holding.symbol).make_price(level)
                reports.append(
                    self._exit_order_report(
                        identifier, slot, order, _standing_status(order), ts_last, level=standing
                    )
                )
            elif level == 0 and order is settled[-1] and order.status == OrderStatus.SUBMITTED:
                reports.append(
                    self._exit_order_report(identifier, slot, order, OrderStatus.REJECTED, ts_last)
                )
            else:
                reports.append(
                    self._exit_order_report(identifier, slot, order, OrderStatus.CANCELED, ts_last)
                )
        return reports

    def _unknown_exit_report(
        self, identifier: int, slot: Slot, holding, ts_last: int
    ) -> OrderStatusReport:
        """The report of a level a position holds that no exit of NT's explains, under its slot's
        generation-zero id: a reduce-only exit of the position's volume at that level."""
        instrument = self._instrument(holding.symbol)
        level = instrument.make_price(_level(holding, slot))
        if holding.type == mirror.POSITION_TYPE_BUY:
            side = OrderSide.SELL
        elif holding.type == mirror.POSITION_TYPE_SELL:
            side = OrderSide.BUY
        else:
            raise MT5OrderError(f"position {identifier}: type {holding.type} is unknown")
        if slot == Slot.SL:
            order_type = OrderType.STOP_MARKET
            price = None
            trigger = level
            trigger_type = TriggerType.DEFAULT
        else:
            order_type = OrderType.LIMIT
            price = level
            trigger = None
            trigger_type = TriggerType.NO_TRIGGER
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=_ExitId(identifier, slot, 0).venue_order_id,
            venue_position_id=PositionId(str(identifier)),
            order_side=side,
            order_type=order_type,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.ACCEPTED,
            quantity=instrument.make_qty(holding.volume),
            filled_qty=Quantity.zero(instrument.size_precision),
            report_id=UUID4(),
            ts_accepted=holding.time_update_msc * 1_000_000,
            ts_last=ts_last,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=None,
            price=price,
            trigger_price=trigger,
            trigger_type=trigger_type,
            post_only=False,
            reduce_only=True,
        )

    def _closed_bracket_reports(
        self, identifier: int, slot: Slot, exits: list[Order], deals, closing
    ) -> list[OrderStatusReport]:
        """A closed position's bracket. When its own deals closed the position, the order bound to
        the execution that closed it reports FILLED by its executions' deals, and until an order is
        bound the occupant stands at its own level; every other order NT holds not closed, and every
        one when another deal closed the position, is canceled."""
        held = [order for order in exits if not order.is_closed]
        bound = None
        occupant = None
        if _bracket_slot(closing) == slot:
            bound = self._bound_exit(closing.order)
            # The order NT holds takes the ticket only once NT applies the bind's update.
            if bound is not None and _exit_id(bound.venue_order_id) is not None:
                bound = None
            if bound is None and held:
                occupant = held[-1]
        ts_last = closing.time_msc * 1_000_000
        reports = []
        for order in exits:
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
            elif not order.is_closed:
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
        venue_order_id = order.venue_order_id
        if venue_order_id is None:
            venue_order_id = self._exit_id_for(order).venue_order_id
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=order.instrument_id,
            venue_order_id=venue_order_id,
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
        order = self._order_of_ticket(ticket)
        if order is not None and _exit_id_of(order) is not None:
            return order
        else:
            return None

    def _executions(self, deals, order: Order) -> list:
        """The deals among `deals` that executed an exit's bracket for it: those of the tickets
        bound to it, but those NT booked to another order of the bracket."""
        orders = self._cache.orders(venue=self.venue)
        slot = self._exit_id_for(order).slot
        executions = []
        for deal in deals:
            booked = _booked(orders, deal, slot)
            if self._bound_exit(deal.order) is order and (booked is None or booked is order):
                executions.append(deal)
        return executions

    async def _executed_exit_report(self, order: Order) -> OrderStatusReport | None:
        """The report of an exit the venue executed: nothing while the execution EA holds a request
        of it; from the bracket it occupied while the bracket reports it; else filled when its
        executions filled it and canceled when they did not, since its bracket no longer holds
        it."""
        report, pending = await self._exit_state(order)
        if report is None and not pending:
            exit_id = self._exit_id_for(order)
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
        """The ticket a report command names, else the one NT's order of its client order id
        holds."""
        order = None
        if command.client_order_id is not None:
            order = self._cache.order(command.client_order_id)
        if command.venue_order_id is not None and command.venue_order_id.value.isdigit():
            return int(command.venue_order_id.value)
        elif order is not None:
            return self._ticket(order)
        else:
            return None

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
        """The client order id and order type behind a deal: NT's order under its ticket, else the
        venue order's type with the in-flight NT order its comment digests, if any."""
        order = self._order_of_ticket(deal.order)
        if order is not None:
            return order.client_order_id, order.order_type
        venue_order = await self._venue_order(deal.order, self._read)
        if venue_order is None:
            return None, None
        else:
            _, order_type = _venue_order_type(venue_order)
            return self._in_flight_by_comment().get(venue_order.comment), order_type

    # ── Identity ──────────────────────────────────────────────────────────────

    def _order_of_ticket(self, ticket: int) -> Order | None:
        """NT's order under a venue ticket: the one NT indexes under it, else the exit that held it
        before its bracket's next execution took another."""
        venue_order_id = VenueOrderId(str(ticket))
        client_order_id = self._cache.client_order_id(venue_order_id)
        if client_order_id is not None:
            return self._cache.order(client_order_id)
        for order in self._cache.orders(venue=self.venue):
            if venue_order_id in order.venue_order_ids:
                return order
        return None

    async def _order_of_execution(self, ticket: int, read) -> Order | None:
        """NT's order under a ticket, else the in-flight one whose digest the comment of the venue
        order under it carries."""
        order = self._order_of_ticket(ticket)
        if order is None:
            venue_order = await self._venue_order(ticket, read)
            if venue_order is not None:
                order = self._in_flight_order(venue_order.comment)
        return order

    def _in_flight_order(self, comment: str) -> Order | None:
        client_order_id = self._in_flight_by_comment().get(comment)
        if client_order_id is not None:
            return self._cache.order(client_order_id)
        else:
            return None

    def _client_order_id_of(self, venue_order) -> ClientOrderId | None:
        """The client order id of a venue order: NT's order's under its ticket, else that of the
        in-flight NT order its comment digests."""
        order = self._order_of_ticket(venue_order.ticket)
        if order is not None:
            return order.client_order_id
        else:
            return self._in_flight_by_comment().get(venue_order.comment)

    def _in_flight_by_comment(self) -> dict[str, ClientOrderId]:
        """NT's open and in-flight orders at this venue, by the comment each carries to it."""
        orders = self._cache.orders_open(venue=self.venue) + self._cache.orders_inflight(
            venue=self.venue
        )
        return {order_comment(order.client_order_id): order.client_order_id for order in orders}

    def _ticket(self, order: Order) -> int | None:
        """The venue ticket of an NT order: its venue order id, else the one NT indexes for it."""
        venue_order_id = order.venue_order_id
        if venue_order_id is None or not venue_order_id.value.isdigit():
            venue_order_id = self._cache.venue_order_id(order.client_order_id)
        if venue_order_id is not None and venue_order_id.value.isdigit():
            return int(venue_order_id.value)
        else:
            return None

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

    async def _holdings(self, symbol: str) -> dict[int, calls.BracketPosition]:
        """The symbol's open positions, whatever magic each carries, by identifier, with the levels
        each holds and the execution EA's bracket requests it does not show yet, in one snapshot:
        a service operation can move a position to a new ticket while its identifier stays."""
        holdings = await self._read(calls.Call.BRACKETS, symbol=symbol)
        return {holding.identifier: holding for holding in holdings}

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


def _command_side(order: Order) -> CommandSide:
    if order.side == OrderSide.BUY:
        return CommandSide.BUY
    else:
        return CommandSide.SELL


def _expiry(order: Order) -> int:
    """The UTC second a GTD order expires at, which the hub converts to the broker's clock; 0, good
    till cancelled, for any other."""
    if order.time_in_force == TimeInForce.GTD:
        return order.expire_time_ns // 1_000_000_000
    else:
        return 0


def _sent_price(price: Price | None) -> float:
    """A price or level as an intent carries it, 0 for none: a bracket level 0 clears its slot."""
    if price is None:
        return 0.0
    else:
        return price.as_double()


def _row_sent(command: Command, row: binary.CommandResult) -> _Sent:
    """What one row of a command's answer proves: sent, done for a bracket the venue already holds
    as asked, or refused, by MT5's retcode or, with none, its runtime error."""
    retcode = row.result["retcode"]
    if retcode == 0:
        reason = f"MQL5 error {row.error}"
    else:
        reason = _retcode_reason(retcode, row.result["comment"])
    if retcode == mirror.TRADE_RETCODE_PLACED:
        return _Sent(SendOutcome.SENT, reason, row)
    elif command in _BRACKET_COMMANDS and retcode == mirror.TRADE_RETCODE_NO_CHANGES:
        return _Sent(SendOutcome.DONE, reason, row)
    else:
        return _Sent(SendOutcome.REFUSED, reason, row)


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


def _command_slot(slot: Slot) -> CommandSlot:
    if slot == Slot.SL:
        return CommandSlot.SL
    else:
        return CommandSlot.TP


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


def _requested_prices(
    request: dict, order_type: OrderType, instrument: InstrumentAny
) -> tuple[Price | None, Price | None]:
    """The limit price and trigger a modify request laid out for an order's type: a limit's price
    and a stop's trigger in its price, a stop-limit's limit in its stoplimit price."""
    if order_type == OrderType.LIMIT:
        return instrument.make_price(request["price"]), None
    elif order_type == OrderType.STOP_MARKET:
        return None, instrument.make_price(request["price"])
    else:
        return instrument.make_price(request["stoplimit"]), instrument.make_price(request["price"])


def _last_update_ms(venue_order) -> int:
    """When the venue last changed an order: when it ended, else when it was set up."""
    if venue_order.time_done_msc != 0:
        return venue_order.time_done_msc
    else:
        return venue_order.time_setup_msc
