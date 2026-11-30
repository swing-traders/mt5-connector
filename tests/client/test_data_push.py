"""The data client's streams over the hub session: a pushed tick and bar as NT data, and the bars a
reconnect missed read back once."""

import asyncio
import calendar
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pytest
from hub_double import tick_rows
from nautilus_trader.common.component import TestClock
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data.messages import (
    SubscribeBars,
    SubscribeMarkPrices,
    SubscribeQuoteTicks,
    UnsubscribeBars,
    UnsubscribeMarkPrices,
    UnsubscribeQuoteTicks,
)
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import Bar, BarType, MarkPriceUpdate, QuoteTick
from nautilus_trader.model.identifiers import ClientId, InstrumentId, Symbol
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency, Price, Quantity
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from session_double import SessionDouble, connected_over

from mt5connector.client.config import MT5Config
from mt5connector.client.constants import MT5_VENUE
from mt5connector.client.data import MT5DataClient
from mt5connector.client.errors import EaError, MT5InstrumentError, ProtocolError, ResponseLost
from mt5connector.client.providers import MT5InstrumentProvider
from mt5connector.wire import binary, mirror
from mt5connector.wire.calls import Source
from mt5connector.wire.history_wire import BAR_PERIOD_S, Series
from mt5connector.wire.push_wire import Stream, Subscription

EURUSD = InstrumentId.from_str("EURUSD.MT5")
# 2025-07-15T09:00:00Z
NINE = 1_752_570_000
SECOND_NS = 1_000_000_000
M1_BID = BarType.from_str("EURUSD.MT5-1-MINUTE-BID-EXTERNAL")
M5_BID = BarType.from_str("EURUSD.MT5-5-MINUTE-BID-EXTERNAL")
W1_BID = BarType.from_str("EURUSD.MT5-1-WEEK-BID-EXTERNAL")
# The broker's weekly opens either side of New York's 2025 spring change, 167 hours apart in UTC:
# 2025-03-02T22:00Z and 2025-03-09T21:00Z.
WEEK_BEFORE = 1_740_952_800
WEEK_AFTER = 1_741_554_000
BARS = np.dtype([*mirror.RATES.dtype, ("time_close", "<i8")])


def instrument():
    """A five-digit pair whose largest order is 100 lots."""
    return CurrencyPair(
        instrument_id=EURUSD,
        raw_symbol=Symbol("EURUSD"),
        base_currency=Currency.from_str("EUR"),
        quote_currency=USD,
        price_precision=5,
        size_precision=2,
        price_increment=Price.from_str("0.00001"),
        size_increment=Quantity.from_str("0.01"),
        multiplier=Quantity.from_str("100000"),
        min_quantity=Quantity.from_str("0.01"),
        max_quantity=Quantity.from_str("100.00"),
        maker_fee=Decimal(0),
        taker_fee=Decimal(0),
        ts_event=0,
        ts_init=0,
    )


class RecordedDataClient(MT5DataClient):
    """The data client with its log calls recorded."""

    def __init__(self, *args, **kwargs):
        self.recorded_log = MagicMock()
        super().__init__(*args, **kwargs)

    @property
    def _log(self):
        return self.recorded_log


class Client:
    """A data client over the push double, its clock at `now` and what it hands NT recorded."""

    def __init__(self, now, *, attached=True):
        self.clock = TestClock()
        self.clock.set_time(now * SECOND_NS)
        provider = MT5InstrumentProvider.__new__(MT5InstrumentProvider)
        InstrumentProvider.__init__(
            provider, InstrumentProviderConfig(load_ids=frozenset({EURUSD}))
        )
        provider._venue = MT5_VENUE
        provider.add(instrument())
        provider.load_ids_async = AsyncMock()
        config = MT5Config(
            account=12345678,
            server="Broker-Demo",
            ws_url="ws://127.0.0.1:9000",
        )
        self.push = SessionDouble(config, asyncio.get_running_loop(), None, None, MagicMock())
        self.client = RecordedDataClient(
            asyncio.get_running_loop(),
            connected_over(self.push, config),
            TestComponentStubs.msgbus(),
            TestComponentStubs.cache(),
            self.clock,
            provider,
            config,
        )
        self.client._handle_data = MagicMock()
        self.push.log = self.client.recorded_log
        if attached:
            # The connection hands the client its frames as its connect has it do.
            self.client._conn.attach_market(
                self.client._on_push_frame, self.client._on_push_reconnect
            )

    def handed(self) -> list:
        return [call.args[0] for call in self.client._handle_data.call_args_list]

    def bars(self) -> list:
        return [item for item in self.handed() if isinstance(item, Bar)]

    def at(self, now):
        self.clock.set_time(now * SECOND_NS)


def quotes(instrument_id=EURUSD):
    return SubscribeQuoteTicks(
        instrument_id=instrument_id,
        client_id=ClientId("MT5"),
        venue=None,
        command_id=UUID4(),
        ts_init=0,
    )


def unquotes(instrument_id=EURUSD):
    return UnsubscribeQuoteTicks(
        instrument_id=instrument_id,
        client_id=ClientId("MT5"),
        venue=None,
        command_id=UUID4(),
        ts_init=0,
    )


def marks(instrument_id=EURUSD):
    return SubscribeMarkPrices(
        instrument_id=instrument_id,
        client_id=ClientId("MT5"),
        venue=None,
        command_id=UUID4(),
        ts_init=0,
    )


def unmarks(instrument_id=EURUSD):
    return UnsubscribeMarkPrices(
        instrument_id=instrument_id,
        client_id=ClientId("MT5"),
        venue=None,
        command_id=UUID4(),
        ts_init=0,
    )


def bars(bar_type):
    return SubscribeBars(
        bar_type=bar_type, client_id=ClientId("MT5"), venue=None, command_id=UUID4(), ts_init=0
    )


def unbars(bar_type):
    return UnsubscribeBars(
        bar_type=bar_type, client_id=ClientId("MT5"), venue=None, command_id=UUID4(), ts_init=0
    )


def tick(bid, ask, time_msc=NINE * 1000 + 123, symbol="EURUSD"):
    """A tick frame as the hub pushes it."""
    fields = {
        "time": time_msc // 1000,
        "bid": bid,
        "ask": ask,
        "last": 0.0,
        "volume": 0,
        "time_msc": time_msc,
        "flags": 6,
        "volume_real": 0.0,
    }
    return binary.Ticks(symbol, tick_rows(fields))


def bar(open_time, timeframe="M1", **fields):
    """A bar frame as the hub pushes it, closing a period after its open unless `fields` say."""
    series = Series(timeframe)
    record = {
        "time": open_time,
        "open": 1.085,
        "high": 1.0852,
        "low": 1.0849,
        "close": 1.0851,
        "tick_volume": 42,
        "spread": 12,
        "real_volume": 0,
        "time_close": open_time + BAR_PERIOD_S[series],
    }
    return binary.Bar("EURUSD", series, record | fields)


async def settle():
    for _ in range(20):
        await asyncio.sleep(0)


# ── Subscriptions ────────────────────────────────────────────────────────────


async def test_connect_hands_nt_the_instruments_its_provider_holds_and_takes_the_sessions_ticks():
    c = Client(NINE, attached=False)

    await c.client._connect()

    assert [item.id for item in c.handed()] == [EURUSD]
    await c.client._disconnect()
    assert c.push.connected


async def test_quotes_and_marks_share_the_symbols_tick_stream_until_neither_is_subscribed():
    c = Client(NINE)
    ticks = Subscription(Stream.TICKS, "EURUSD")

    await c.client._subscribe_quote_ticks(quotes())
    await c.client._subscribe_mark_prices(marks())
    assert c.push.wanted == [ticks]
    await c.client._unsubscribe_quote_ticks(unquotes())
    assert c.push.wanted == [ticks]
    await c.client._unsubscribe_mark_prices(unmarks())
    assert c.push.wanted == []


async def test_external_bars_subscribe_their_symbols_series_once_for_every_price_type():
    c = Client(NINE)
    m1_last = BarType.from_str("EURUSD.MT5-1-MINUTE-LAST-EXTERNAL")

    await c.client._subscribe_bars(bars(M1_BID))
    await c.client._subscribe_bars(bars(m1_last))
    assert c.push.wanted == [Subscription(Stream.BARS, "EURUSD", Series.M1)]
    await c.client._unsubscribe_bars(unbars(M1_BID))
    assert c.push.wanted == [Subscription(Stream.BARS, "EURUSD", Series.M1)]
    await c.client._unsubscribe_bars(unbars(m1_last))
    assert c.push.wanted == []


async def test_a_bar_type_the_terminal_has_no_timeframe_for_is_refused():
    c = Client(NINE)

    with pytest.raises(ValueError, match="7-MINUTE"):
        await c.client._subscribe_bars(bars(BarType.from_str("EURUSD.MT5-7-MINUTE-BID-EXTERNAL")))
    assert c.push.wanted == []


# ── Ticks ────────────────────────────────────────────────────────────────────


async def test_a_tick_is_a_quote_tick_sized_at_the_largest_order_and_a_mark_at_its_mid():
    c = Client(NINE + 1)

    c.push.deliver(tick(1.08500, 1.08512))

    quote, mark = c.handed()
    assert isinstance(quote, QuoteTick)
    assert (quote.instrument_id, quote.bid_price, quote.ask_price) == (
        EURUSD,
        Price.from_str("1.08500"),
        Price.from_str("1.08512"),
    )
    assert (quote.bid_size, quote.ask_size) == (Quantity.from_str("100.00"),) * 2
    assert (quote.ts_event, quote.ts_init) == (
        (NINE * 1000 + 123) * 1_000_000,
        (NINE + 1) * SECOND_NS,
    )
    assert isinstance(mark, MarkPriceUpdate)
    assert mark.instrument_id == EURUSD
    assert mark.value.as_decimal() == Decimal("1.08506")
    assert (mark.ts_event, mark.ts_init) == (quote.ts_event, quote.ts_init)


async def test_a_mid_between_two_ticks_of_the_grid_is_kept_at_full_precision():
    c = Client(NINE + 1)

    c.push.deliver(tick(1.08500, 1.08511))

    assert c.handed()[1].value.as_decimal() == Decimal("1.085055")


async def test_a_tick_of_a_symbol_not_loaded_is_refused():
    c = Client(NINE + 1)

    c.push.deliver(tick(1.085, 1.0852, symbol="XAUUSD"))

    assert c.handed() == []
    (failed,) = c.client._log.exception.call_args_list
    assert isinstance(failed.args[1], MT5InstrumentError)
    assert "XAUUSD" in str(failed.args[1])


# ── Bars ─────────────────────────────────────────────────────────────────────


async def test_a_pushed_bar_is_the_venue_bar_at_the_venues_prices_and_close():
    c = Client(NINE + 1)
    await c.client._subscribe_bars(bars(M5_BID))

    c.at(NINE + 301)
    c.push.deliver(bar(NINE, "M5"))

    (pushed,) = c.bars()
    assert pushed.bar_type == M5_BID
    assert (pushed.open, pushed.high, pushed.low, pushed.close) == (
        Price.from_str("1.08500"),
        Price.from_str("1.08520"),
        Price.from_str("1.08490"),
        Price.from_str("1.08510"),
    )
    assert pushed.volume == Quantity.from_int(42)
    assert pushed.ts_event == pushed.ts_init == (NINE + 300) * SECOND_NS


async def test_a_bar_of_a_series_not_subscribed_hands_nothing():
    c = Client(NINE + 1)
    await c.client._subscribe_bars(bars(M1_BID))

    c.push.deliver(bar(NINE, "M5"))

    assert c.bars() == []


class History:
    """The history's bars, each closing a period after its open: each read waits until a test
    releases it, then answers the opens of `opens` its window holds."""

    def __init__(self, *opens):
        self.opens = opens
        self.reads = []
        self.gates = []

    async def __call__(self, session, symbol, series, start, end, *, source=None):
        gate = asyncio.Event()
        self.reads.append((symbol, series, start, end))
        self.gates.append(gate)
        await asyncio.wait_for(gate.wait(), 5)
        return closed_rows(
            *((t, t + BAR_PERIOD_S[series]) for t in self.opens if start <= t <= end)
        )


# The broker's weekly bars either side of New York's 2025 autumn change: the first opened
# 2025-11-01T21:00Z and closed 169 hours later, 2025-11-08T22:00Z, where the second opened.
AUTUMN_WEEK = calendar.timegm((2025, 11, 1, 21, 0, 0))
AUTUMN_CLOSE = calendar.timegm((2025, 11, 8, 22, 0, 0))
NEXT_CLOSE = calendar.timegm((2025, 11, 15, 22, 0, 0))


def closed_rows(*opens_and_closes):
    return np.array(
        [(t, 1.085, 1.0852, 1.0849, 1.0851, 42, 12, 0, closed) for t, closed in opens_and_closes],
        dtype=BARS,
    )


class ClosedHistory(History):
    """The history's bars, each with its close, answered as History answers."""

    async def __call__(self, session, symbol, series, start, end, *, source=None):
        gate = asyncio.Event()
        self.reads.append((symbol, series, start, end))
        self.gates.append(gate)
        await asyncio.wait_for(gate.wait(), 5)
        return closed_rows(*((t, closed) for t, closed in self.opens if start <= t <= end))


async def until(condition):
    for _ in range(300):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the condition never held")


def opens(c) -> list[int]:
    return [item.ts_event // SECOND_NS - 60 for item in c.bars()]


async def test_after_a_reconnect_the_first_pushed_bar_bounds_one_read_of_the_bars_missed():
    c = Client(NINE + 30)
    await c.client._subscribe_bars(bars(M1_BID))
    c.at(NINE + 65)
    c.push.deliver(bar(NINE))
    history = History(NINE + 60, NINE + 120, NINE + 180, NINE + 240, NINE + 300)

    with patch("mt5connector.client.history.bars", new=history):
        c.at(NINE + 310)
        c.push.reconnect()
        c.at(NINE + 360)
        c.push.deliver(bar(NINE + 300))
        await until(lambda: history.reads)
        c.push.deliver(bar(NINE + 360))
        held = opens(c)
        history.gates[0].set()
        await until(lambda: len(c.bars()) == 7)

    assert history.reads == [("EURUSD", Series.M1, NINE - 59, NINE + 299)]
    assert held == [NINE]
    assert opens(c) == [NINE + 60 * minute for minute in range(7)]


async def test_a_bar_that_closed_before_the_hub_restored_the_subscription_is_read_back():
    c = Client(NINE + 30)
    await c.client._subscribe_bars(bars(M1_BID))
    c.at(NINE + 60)
    c.push.deliver(bar(NINE))
    history = History(NINE + 60, NINE + 120)

    with patch("mt5connector.client.history.bars", new=history):
        c.at(NINE + 119)
        c.push.reconnect()
        c.at(NINE + 180)
        c.push.deliver(bar(NINE + 120))
        await until(lambda: history.reads)
        history.gates[0].set()
        await until(lambda: len(c.bars()) == 3)

    assert opens(c) == [NINE, NINE + 60, NINE + 120]


async def test_a_second_reconnect_during_a_read_back_leaves_the_last_read_to_hand_every_bar():
    c = Client(NINE + 30)
    await c.client._subscribe_bars(bars(M1_BID))
    c.at(NINE + 60)
    c.push.deliver(bar(NINE))
    history = History(NINE + 60, NINE + 120, NINE + 180, NINE + 240)

    with patch("mt5connector.client.history.bars", new=history):
        c.at(NINE + 130)
        c.push.reconnect()
        c.at(NINE + 180)
        c.push.deliver(bar(NINE + 120))
        await until(lambda: len(history.reads) == 1)
        c.at(NINE + 250)
        c.push.reconnect()
        c.at(NINE + 300)
        c.push.deliver(bar(NINE + 240))
        await until(lambda: len(history.reads) == 2)
        history.gates[0].set()
        await asyncio.sleep(0.1)
        after_the_first = opens(c)
        history.gates[1].set()
        await until(lambda: len(c.bars()) == 5)

    assert history.reads == [
        ("EURUSD", Series.M1, NINE - 59, NINE + 119),
        ("EURUSD", Series.M1, NINE - 59, NINE + 239),
    ]
    assert after_the_first == [NINE]
    assert opens(c) == [NINE, NINE + 60, NINE + 120, NINE + 180, NINE + 240]


async def test_a_reconnect_with_no_bar_missed_reads_nothing_and_hands_no_bar_twice():
    c = Client(NINE + 30)
    await c.client._subscribe_bars(bars(M1_BID))
    c.at(NINE + 60)
    c.push.deliver(bar(NINE))
    history = History(NINE, NINE + 60)

    with patch("mt5connector.client.history.bars", new=history):
        c.push.reconnect()
        c.at(NINE + 120)
        c.push.deliver(bar(NINE + 60))
        await until(lambda: len(c.bars()) == 2)

    assert history.reads == []
    assert opens(c) == [NINE, NINE + 60]


@pytest.mark.parametrize(
    "failed",
    [
        EaError("copy_rates_range: the terminal's read failed", 4401),
        ProtocolError("hub session: part 1 of request 7, not 0"),
    ],
    ids=lambda failed: type(failed).__name__,
)
async def test_a_failed_read_back_is_an_error_and_the_held_bars_go_on(failed):
    c = Client(NINE + 30)
    await c.client._subscribe_bars(bars(M1_BID))

    with patch("mt5connector.client.history.bars", side_effect=failed) as history_bars:
        c.at(NINE + 190)
        c.push.reconnect()
        c.at(NINE + 240)
        c.push.deliver(bar(NINE + 180))
        await until(lambda: c.bars())

    history_bars.assert_awaited_once_with(
        c.push, "EURUSD", Series.M1, NINE - 89, NINE + 179, source=Source.TERMINAL
    )
    assert opens(c) == [NINE + 180]
    (error,) = c.client._log.error.call_args_list
    assert error.args[0].endswith(f"not read back: {failed}")


async def test_a_read_back_whose_answer_is_lost_is_an_error_and_the_held_bars_go_on():
    c = Client(NINE + 30)
    await c.client._subscribe_bars(bars(M1_BID))

    lost = ResponseLost("hub session: copy_rates_range: unanswered: the hub connection was lost")
    with patch("mt5connector.client.history.bars", side_effect=lost):
        c.at(NINE + 190)
        c.push.reconnect()
        c.at(NINE + 240)
        c.push.deliver(bar(NINE + 180))
        await until(lambda: c.bars())
        c.at(NINE + 300)
        c.push.deliver(bar(NINE + 240))

    assert opens(c) == [NINE + 180, NINE + 240]
    assert len(c.client._log.error.call_args_list) == 1


async def test_the_read_back_takes_every_bar_closing_by_the_first_pushed_ones_open_across_dst():
    c = Client(WEEK_BEFORE + 3_600)
    await c.client._subscribe_bars(bars(W1_BID))
    history = ClosedHistory((WEEK_BEFORE, WEEK_AFTER), (WEEK_AFTER, WEEK_AFTER + 604_800))

    with patch("mt5connector.client.history.bars", new=history):
        c.at(WEEK_AFTER + 60)
        c.push.reconnect()
        c.at(WEEK_AFTER + 604_800)
        c.push.deliver(bar(WEEK_AFTER, "W1"))
        await until(lambda: history.reads)
        history.gates[0].set()
        await until(lambda: len(c.bars()) == 2)

    assert [item.ts_event // SECOND_NS for item in c.bars()] == [WEEK_AFTER, WEEK_AFTER + 604_800]


async def test_a_pushed_bar_is_stamped_at_the_close_its_frame_carries():
    c = Client(AUTUMN_WEEK + 86_400)
    await c.client._subscribe_bars(bars(W1_BID))

    c.at(AUTUMN_CLOSE + 60)
    c.push.deliver(bar(AUTUMN_WEEK, "W1", time_close=AUTUMN_CLOSE))

    (pushed,) = c.bars()
    assert pushed.ts_event == pushed.ts_init == AUTUMN_CLOSE * SECOND_NS


async def test_a_bar_closing_after_the_subscription_is_handed_however_long_it_ran():
    c = Client(AUTUMN_CLOSE - 1_800)
    await c.client._subscribe_bars(bars(W1_BID))

    c.at(AUTUMN_CLOSE + 86_400)
    c.push.deliver(bar(AUTUMN_WEEK, "W1", time_close=AUTUMN_CLOSE))

    assert [item.ts_event for item in c.bars()] == [AUTUMN_CLOSE * SECOND_NS]


async def test_the_read_back_takes_the_bar_forming_at_the_subscription_across_the_autumn_change():
    c = Client(AUTUMN_CLOSE - 1_800)
    await c.client._subscribe_bars(bars(W1_BID))
    history = ClosedHistory((AUTUMN_WEEK, AUTUMN_CLOSE), (AUTUMN_CLOSE, NEXT_CLOSE))

    with patch("mt5connector.client.history.bars", new=history):
        c.at(AUTUMN_CLOSE + 60)
        c.push.reconnect()
        c.at(NEXT_CLOSE + 60)
        c.push.deliver(bar(AUTUMN_CLOSE, "W1", time_close=NEXT_CLOSE))
        await until(lambda: history.reads)
        history.gates[0].set()
        await until(lambda: len(c.bars()) == 2)

    assert [item.ts_event // SECOND_NS for item in c.bars()] == [AUTUMN_CLOSE, NEXT_CLOSE]
