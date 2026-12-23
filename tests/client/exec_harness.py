"""An execution client wired to real NT components over doubles of its connection and of its hub
session, recording what the client emits and logs."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.common.enums import LogLevel
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core.fsm import InvalidStateTrigger
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import OrderSide, OrderStatus, TimeInForce
from nautilus_trader.model.identifiers import (
    AccountId,
    InstrumentId,
    PositionId,
    StrategyId,
    Symbol,
    TradeId,
    TraderId,
    VenueOrderId,
)
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency, Price, Quantity
from nautilus_trader.portfolio.portfolio import Portfolio
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from session_double import ExecSession, connected_over, deal_added, verdict_of
from venue_doubles import account_info, trade_deal, trade_order, trade_position

from mt5connector.client import execution
from mt5connector.client.config import MT5Config
from mt5connector.client.connection import AccountSnapshot
from mt5connector.client.execution import MT5LiveExecutionClient
from mt5connector.client.providers import MT5InstrumentProvider
from mt5connector.wire import mirror


def account_id_of(login: int, trader_id: str, venue: str = "MT5") -> AccountId:
    """The account id a trader books under on an account at `venue`: the venue, the first 8 hex
    digits of the SHA-256 of the login's decimal string, and the trader's magic — the first 8 bytes
    of the SHA-256 of its id, masked to 63 bits."""
    login_hash = sha256(str(login).encode("utf-8")).hexdigest()[:8]
    digest = sha256(trader_id.encode("utf-8")).digest()
    magic = int.from_bytes(digest[:8], "big") & 0x7FFF_FFFF_FFFF_FFFF
    return AccountId(f"{venue}-{login_hash}-{magic}")


TRADER_ID = TraderId("TESTER-001")
STRATEGY_ID = StrategyId("S-001")
ACCOUNT_ID = account_id_of(12345678, TRADER_ID.value)
MAGIC = execution.magic_for(TRADER_ID)
EURUSD = InstrumentId.from_str("EURUSD.MT5")

# The flags of `symbol_info().filling_mode`, as MQL5 documents them.
FILLING_FOK = 1
FILLING_IOC = 2
FILLING_BOC = 4


def instrument(
    symbol: str = "EURUSD",
    filling_mode: int = FILLING_FOK | FILLING_IOC,
    lot_step: str = "0.01",
    leverage: str = "500",
):
    """A five-digit pair settling in USD, sized in steps of `lot_step` lots, its margin stamped at
    `leverage`, as the provider types it."""
    step = Quantity.from_str(lot_step)
    return CurrencyPair(
        instrument_id=InstrumentId(Symbol(symbol), EURUSD.venue),
        raw_symbol=Symbol(symbol),
        base_currency=Currency.from_str("EUR"),
        quote_currency=USD,
        price_precision=5,
        size_precision=step.precision,
        price_increment=Price.from_str("0.00001"),
        size_increment=step,
        multiplier=Quantity.from_str("100000"),
        min_quantity=step,
        max_quantity=Quantity(500, step.precision),
        maker_fee=Decimal(0),
        taker_fee=Decimal(0),
        ts_event=0,
        ts_init=0,
        info={"filling_mode": filling_mode, "margin": {"leverage": leverage}},
    )


def ours_order(**fields):
    return trade_order(**({"magic": MAGIC} | fields))


def ours_deal(**fields):
    return trade_deal(**({"magic": MAGIC} | fields))


def ours_position(**fields):
    return trade_position(**({"magic": MAGIC} | fields))


class RecordedExecClient(MT5LiveExecutionClient):
    """The execution client with its log calls recorded."""

    def __init__(self, *args, **kwargs):
        self.recorded_log = MagicMock()
        super().__init__(*args, **kwargs)

    @property
    def _log(self):
        return self.recorded_log


def config(**fields) -> MT5Config:
    return MT5Config(
        account=12345678,
        server="Broker-Demo",
        **{"ws_url": "ws://127.0.0.1:9000", **fields},
    )


@dataclass
class Harness:
    """One client under test, with what it emitted."""

    client: RecordedExecClient
    push: ExecSession
    venue: MagicMock
    conn: MagicMock
    cache: object
    factory: OrderFactory
    ledger: list
    instruments: dict
    # The clock the client, its factory and NT's components read: the wall clock.
    clock: LiveClock

    @property
    def events(self) -> list:
        """The order events the client emitted, in order."""
        return [item for item in self.ledger if type(item).__name__.startswith("Order")]

    def names(self) -> list[str]:
        """The class names of everything the client emitted, account states included, in order."""
        return [type(item).__name__ for item in self.ledger]

    def logged(self, level: LogLevel) -> list[str]:
        calls = getattr(self.client.recorded_log, level.name.lower()).call_args_list
        return [call.args[0] for call in calls]

    async def connect(self) -> None:
        """Connects the client and stops its account loop, so a test drives each turn itself, then
        forgets what connecting emitted and read."""
        await self.connect_keeping_events()
        self.ledger.clear()
        self.push.requests.clear()
        self.venue.reset_mock()
        self.conn.account_info.reset_mock()

    async def connect_keeping_events(self) -> None:
        """Connects the client and stops its account loop, keeping what connecting emitted."""
        await self.client._connect()
        self.client._account_task.cancel()
        try:
            await self.client._account_task
        except asyncio.CancelledError:
            pass

    async def drained(self) -> None:
        """Waits until every task the client runs for the frames delivered has ended."""
        while self.client._handlers:
            await asyncio.gather(*self.client._handlers, return_exceptions=True)

    async def delivered(self, *frames) -> None:
        """Delivers each frame in turn, each one's handling ended before the next is delivered."""
        for frame in frames:
            self.push.deliver(frame)
            await self.drained()

    async def deals_added(self, *deals) -> None:
        """The venue adding each deal to its history and pushing its DEAL_ADD, in turn; its history
        answers every other read as it did."""
        previous = self.venue.history_deals_get.side_effect
        try:
            for deal in deals:
                self.venue.history_deals_get.side_effect = _history_holding(deal, self.venue)
                await self.delivered(deal_added(deal))
        finally:
            self.venue.history_deals_get.side_effect = previous

    def advance(self, seconds: float) -> None:
        """Moves the execution EA's clock on by `seconds`."""
        self.push.now_ms += int(seconds * 1000)

    def ea_restart(self) -> None:
        """The execution EA starting again, keeping nothing of the bracket requests it sent."""
        self.push.ea_restart()

    async def verdict(self, retcode=mirror.TRADE_RETCODE_DONE, *, request_id=None, **result):
        """The venue's verdict on the last command answered sent, or on the one sent under
        `request_id`: the REQUEST transaction carrying the request whole and `retcode`."""
        if request_id is None:
            request_id = list(self.push.sent)[-1]
        await self.delivered(verdict_of(self.push.sent[request_id], request_id, retcode, **result))

    def place(self, order, status: OrderStatus = OrderStatus.ACCEPTED, ticket=None, position=None):
        """Adds an NT order to the cache, sent against `position` when one is named, advanced to
        SUBMITTED, ACCEPTED under `ticket`, or FILLED under `ticket`."""
        position_id = None
        if position is not None:
            position_id = PositionId(str(position))
        self.cache.add_order(order, position_id)
        if status in (OrderStatus.SUBMITTED, OrderStatus.ACCEPTED, OrderStatus.FILLED):
            order.apply(TestEventStubs.order_submitted(order, account_id=ACCOUNT_ID))
        if status in (OrderStatus.ACCEPTED, OrderStatus.FILLED):
            order.apply(
                TestEventStubs.order_accepted(
                    order, account_id=ACCOUNT_ID, venue_order_id=VenueOrderId(str(ticket))
                )
            )
        if status == OrderStatus.FILLED:
            order.apply(
                TestEventStubs.order_filled(
                    order,
                    self.instruments["EURUSD"],
                    account_id=ACCOUNT_ID,
                    venue_order_id=VenueOrderId(str(ticket)),
                    trade_id=TradeId(f"T-{ticket}"),
                )
            )
        self.cache.update_order(order)
        return order

    def market(self, side=OrderSide.BUY, quantity="0.01", **kwargs):
        return self.factory.market(EURUSD, side, Quantity.from_str(quantity), **kwargs)

    def limit(self, side=OrderSide.BUY, quantity="0.01", price="1.08000", **kwargs):
        return self.factory.limit(
            EURUSD, side, Quantity.from_str(quantity), Price.from_str(price), **kwargs
        )

    def stop_market(self, side=OrderSide.BUY, quantity="0.01", trigger="1.09000", **kwargs):
        return self.factory.stop_market(
            EURUSD, side, Quantity.from_str(quantity), Price.from_str(trigger), **kwargs
        )

    def stop_limit(
        self, side=OrderSide.SELL, quantity="0.01", price="1.07000", trigger="1.07500", **kwargs
    ):
        return self.factory.stop_limit(
            EURUSD,
            side,
            Quantity.from_str(quantity),
            Price.from_str(price),
            Price.from_str(trigger),
            **kwargs,
        )


def applying(ledger: list, cache):
    """NT's engine as a client's events reach it: each recorded in `ledger`, then applied to the
    order `cache` holds; a transition the order refuses, or a fill it already booked, is not
    applied."""

    def process(event):
        ledger.append(event)
        order = cache.order(event.client_order_id)
        if order is not None:
            try:
                order.apply(event)
            except (InvalidStateTrigger, KeyError):
                pass
            else:
                cache.update_order(order)

    return process


def gtd(day: str = "2026-10-04T00:00:00Z") -> dict:
    return {"time_in_force": TimeInForce.GTD, "expire_time": pd.Timestamp(day)}


def build(venue, *, instruments=None, account=None, cache=None, loads=None, **settings) -> Harness:
    """A client of the trader TRADER_ID whose hub session `venue` answers, with EURUSD loaded unless
    `instruments` names others, trading what `loads` names, else every instrument loaded, by id, its
    connection and its session reporting `account`, over `cache` when one is given: a restart's
    client over what NT kept. NT's portfolio keeps the account the client reports."""
    clock = LiveClock()
    msgbus = MessageBus(trader_id=TRADER_ID, clock=clock)
    ledger = []
    if cache is None:
        cache = TestComponentStubs.cache()
    Portfolio(msgbus, cache, clock)
    msgbus.register(endpoint="ExecEngine.process", handler=applying(ledger, cache))
    msgbus.subscribe(topic="events.account.*", handler=ledger.append)
    loaded = {item.raw_symbol.value: item for item in (instruments or [instrument()])}
    if loads is None:
        loads = InstrumentProviderConfig(load_ids=frozenset(item.id for item in loaded.values()))

    loop = asyncio.get_running_loop()
    push = ExecSession(venue, config(**settings), loop, None, None, None)
    conn = connected_over(
        push, config(**settings), account=AccountSnapshot.from_mt5(account or account_info())
    )
    conn.account_info = AsyncMock(return_value=AccountSnapshot.from_mt5(account or account_info()))
    conn.terminal_info = AsyncMock(return_value={"connected": True, "trade_allowed": True})
    venue.account_info.return_value = account or account_info()

    provider = MagicMock(spec=MT5InstrumentProvider)
    provider.initialize = AsyncMock()
    provider.list_all.return_value = list(loaded.values())
    provider.get_instrument.side_effect = loaded.get
    provider.find.side_effect = {item.id: item for item in loaded.values()}.get

    client = RecordedExecClient(
        loop=loop,
        connection=conn,
        account=AccountSnapshot.from_mt5(account or account_info()),
        msgbus=msgbus,
        cache=cache,
        clock=clock,
        instrument_provider=provider,
        config=config(**settings),
        loads=loads,
    )
    factory = OrderFactory(trader_id=TRADER_ID, strategy_id=STRATEGY_ID, clock=clock)
    # The session double logs where the client does, as its own session did.
    push.log = push._log = client.recorded_log
    return Harness(client, push, venue, conn, cache, factory, ledger, loaded, clock)


def _history_holding(deal, venue):
    """The venue's history_deals_get, answering the deal under its ticket as well."""
    previous = venue.history_deals_get.side_effect
    answer = venue.history_deals_get.return_value

    def history_deals_get(*args, ticket=None, **kwargs):
        if ticket == deal.ticket:
            return (deal,)
        elif previous is not None:
            return previous(*args, ticket=ticket, **kwargs)
        else:
            return answer

    return history_deals_get
