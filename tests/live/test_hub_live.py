"""The hub and its EAs in two running images, through the client's hub session; runs only when
MT5_LIVE_HUB_SYMBOL names a symbol their account trades, weekends included. MT5_LIVE_HUB_URL names
the hub of a terminal whose MaxBars is the ceiling, MT5_LIVE_CAPPED_HUB_URL one whose MaxBars is
capped; the server README's live-tier playbook starts both."""

import asyncio
import hashlib
import json
import logging
import os
import time
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import prepare_live
import pytest
import tickgen_oracle as oracle
from certification import SYNCED_S as SYNCED_S
from certification import health, observed_pending, with_chart_service
from certification import synced as history_answer
from nautilus_trader.core.nautilus_pyo3 import WebSocketClientError

from functional.categories import Category
from mt5connector.client.config import MT5Config
from mt5connector.client.errors import InvalidWindow
from mt5connector.client.hub import Answered, HubSession
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.broker_clock import BrokerClock
from mt5connector.wire.history_wire import BAR_TIMEFRAME, Series
from mt5connector.wire.push_wire import (
    ChartRole,
    CommandKind,
    CommandSide,
    Stream,
    Subscription,
    TransactionType,
)

HUB_URL = os.environ.get("MT5_LIVE_HUB_URL", "ws://127.0.0.1:9000")
CAPPED_HUB_URL = os.environ.get("MT5_LIVE_CAPPED_HUB_URL", "ws://127.0.0.1:9001")
SYMBOL = os.environ.get("MT5_LIVE_HUB_SYMBOL")

pytestmark = [
    pytest.mark.category(Category.HUB_READS),
    pytest.mark.skipif(SYMBOL is None, reason="MT5_LIVE_HUB_SYMBOL is not set"),
]

NS = 1_000_000_000
Call = calls.Call
# How long a call may stay deferred while the clock verifies or a chart opens.
ANSWERED_S = 120
# The magic every order of this tier carries, by which a resting one is found and removed.
MAGIC = 7_114_001
DAY_S = 86_400
HOUR_S = 3_600
MINUTE_S = 60
# The hub's default broker clock, on whose bar opens the generator stamps a minute's ticks.
CLOCK = BrokerClock(ZoneInfo("America/New_York"), timedelta(hours=7))
# How far before a read began a bar must have opened to be the same in every read of it.
STABLE_S = 15 * MINUTE_S
# The account history a deal read by its ticket is picked from.
HISTORY_DAYS = 90
# The longest a publisher's read may take while its symbol's ticks download.
TICK_READ_S = 1.0
# The sessions that command at once.
SENDERS = 10
# The symbols tried for one no publisher serves: a rerun inside the hub's idle period finds the
# charts the last run opened still serving.
UNSERVED_CANDIDATES = 5
_SETTLED = frozenset(
    {mirror.TRADE_RETCODE_PLACED, mirror.TRADE_RETCODE_DONE, mirror.TRADE_RETCODE_DONE_PARTIAL}
)

logger = logging.getLogger(__name__)


class Log:
    """The session's logger: NT's Logger methods onto the test's logging."""

    def debug(self, message: str) -> None:
        logger.debug(message)

    def info(self, message: str) -> None:
        logger.info(message)

    def warning(self, message: str) -> None:
        logger.warning(message)

    def error(self, message: str) -> None:
        logger.error(message)

    def exception(self, message: str, failure: BaseException) -> None:
        logger.error("%s: %r", message, failure)


class Owner:
    """What a session hands its owner, in order."""

    def __init__(self) -> None:
        self.frames: list = []

    def on_frame(self, frame) -> None:
        self.frames.append(frame)

    async def first(self, matches, timeout_s: float):
        """The first frame handed that matches, waiting at most `timeout_s` for one."""
        deadline = time.monotonic() + timeout_s
        while True:
            found = [frame for frame in self.frames if matches(frame)]
            if found:
                return found[0]
            elif time.monotonic() > deadline:
                raise AssertionError(f"no matching frame within {timeout_s} s")
            await asyncio.sleep(0.1)


class Stamped(Owner):
    """What a session hands its owner, in order, and when each was handed."""

    def __init__(self) -> None:
        super().__init__()
        self.handed: list[float] = []

    def on_frame(self, frame) -> None:
        self.handed.append(time.monotonic())
        super().on_frame(frame)

    def when(self, matches) -> float:
        """When the first frame that matches was handed."""
        return next(
            at for at, frame in zip(self.handed, self.frames, strict=True) if matches(frame)
        )


def verdict_of(request_id: int):
    """Whether a frame is the REQUEST transaction carrying `request_id`."""

    def matches(frame) -> bool:
        return (
            isinstance(frame, binary.TradeTransaction)
            and frame.transaction["type"] == TransactionType.REQUEST
            and frame.result["request_id"] == request_id
        )

    return matches


def config(url: str) -> MT5Config:
    # The session reads the hub's URL and its reconnect delays alone; the account is the image's.
    return MT5Config(
        account=1,
        server="unused",
        ws_url=url,
    )


async def connected(owner: Owner, url: str = HUB_URL) -> HubSession:
    session = HubSession(config(url), asyncio.get_running_loop(), owner.on_frame, None, Log())
    await session.connect()
    return session


async def ask(session: HubSession, call: Call, **arguments) -> Answered:
    """A call's answer, asked again on each deferring answer, within ANSWERED_S."""
    if calls.CALLS[call].role in (ChartRole.PUBLISHER, ChartRole.HISTORY):
        return await with_chart_service(
            session._config.ws_url,
            asyncio.wait_for(session.deferring(call, **arguments), ANSWERED_S),
        )
    return await asyncio.wait_for(session.deferring(call, **arguments), ANSWERED_S)


async def synced(session, call, **arguments):
    return await with_chart_service(
        session._config.ws_url, history_answer(session, call, **arguments)
    )


async def m1_bars(session: HubSession, start: int, end: int) -> np.ndarray:
    """M1 bars closing in the reference interval, whose bounds are UTC seconds."""
    window = {"date_from": (start) * NS, "date_to": (end) * NS}
    answered = await synced(
        session, Call.COPY_RATES_RANGE, symbol=SYMBOL, timeframe=mirror.TIMEFRAME_M1, **window
    )
    return answered.result


async def info_ticks(session: HubSession, start_ns: int, end_ns: int) -> np.ndarray:
    """Quote ticks in the exact inclusive nanosecond reference interval."""
    window = {"date_from": start_ns, "date_to": end_ns, "flags": mirror.COPY_TICKS_INFO}
    answered = await synced(session, Call.COPY_TICKS_RANGE, symbol=SYMBOL, **window)
    return answered.result


async def ranges(session: HubSession) -> calls.Ranges:
    """The symbol's ranges, asked again while its history EA measures it."""
    return (await synced(session, Call.RANGES, symbol=SYMBOL)).result


def generated_quotes(bar, direction: int, digits: int) -> list[tuple]:
    """The ticks the every-tick generator makes of a bar in `direction`, inside its minute: the bid
    path and stamps of the fitted rules, the ask the bid plus the bar's own spread in points, zero
    included, and no volume."""
    o, h, low, c = (
        round(float(bar[field]) * 10**digits) for field in ("open", "high", "low", "close")
    )
    volume = int(bar["tick_volume"])
    bids = oracle.bids(o, h, low, c, volume, direction)
    opened = int(bar["time"])
    offsets = oracle.offsets_ms(CLOCK.to_broker(opened), volume, len(bids))
    flags = mirror.TICK_FLAG_BID | mirror.TICK_FLAG_ASK
    quotes = []
    for offset, points in zip(offsets, bids, strict=True):
        bid = round(points * 10.0**-digits, digits)
        ask = round(bid + int(bar["spread"]) * 10.0**-digits, digits)
        stamp = opened * 1000 + offset
        quotes.append((stamp // 1000, bid, ask, 0.0, 0, stamp, flags, 0.0))
    return quotes


def minute_quotes(ticks: np.ndarray, opened: int, digits: int) -> list[tuple]:
    """The ticks of the minute opened at `opened`, true-UTC seconds, their asks at the digits."""
    minute = ticks[
        (ticks["time_msc"] >= opened * 1000) & (ticks["time_msc"] < opened * 1000 + 60_000)
    ]
    return [
        (
            int(tick["time"]),
            float(tick["bid"]),
            round(float(tick["ask"]), digits),
            float(tick["last"]),
            int(tick["volume"]),
            int(tick["time_msc"]),
            int(tick["flags"]),
            float(tick["volume_real"]),
        )
        for tick in minute
    ]


async def spread_day(session: HubSession, m1_floor: int) -> int | None:
    """The first UTC day from the first M1 bar's open on which a bar records a spread, found by
    bisection, the predicate monotone from the first such bar on; None when today holds none."""

    async def recorded(day: int) -> bool:
        bars = await m1_bars(session, day + MINUTE_S, day + DAY_S)
        return bool(np.any(bars["spread"] > 0))

    first_open = m1_floor - MINUTE_S
    lo = first_open - first_open % DAY_S
    hi = int(time.time()) // DAY_S * DAY_S
    if not await recorded(hi):
        return None
    elif await recorded(lo):
        return lo
    while hi - lo > DAY_S:
        middle = lo + (hi - lo) // DAY_S // 2 * DAY_S
        if await recorded(middle):
            hi = middle
        else:
            lo = middle
    return hi


async def symbol_digits(session: HubSession) -> int:
    return (await ask(session, Call.SYMBOL_INFO, symbol=SYMBOL)).result.digits


def minute_times(ticks: np.ndarray, bar) -> list[int]:
    """The time_msc of each tick of the bar's minute."""
    opened = int(bar["time"]) * 1000
    return [int(stamp) for stamp in ticks["time_msc"] if opened <= stamp < opened + 60_000]


def at_the_generators_offsets(stamps: list[int], opened: int, volumes: tuple[int, ...]) -> bool:
    """Whether the stamps of the minute opened at `opened`, true-UTC seconds, are the generator's
    schedule for one of `volumes` and their count: the synthesis's signature, which no venue tick
    history carries."""
    offsets = [stamp - opened * 1000 for stamp in stamps]
    return len(offsets) > 0 and any(
        offsets == oracle.offsets_ms(CLOCK.to_broker(opened), volume, len(offsets))
        for volume in volumes
        if volume >= 1
    )


def _iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat(timespec="minutes")


def is_struct(value, layout: str) -> bool:
    return isinstance(value, calls.STRUCT_TYPES[layout])


def refused_order(info, price: float) -> dict:
    """The submit intent of a buy limit at the smallest volume whose expiry passed an hour ago: the
    venue refuses it, so nothing ever rests."""
    return {
        "symbol": info.name,
        "magic": MAGIC,
        "comment": "refused",
        "side": CommandSide.BUY,
        "kind": CommandKind.LIMIT,
        "volume": info.volume_min,
        "price": round(price, info.digits),
        "trigger": 0.0,
        "expiry": int(time.time()) - HOUR_S,
        "deviation": 0,
    }


def sent_row(answered):
    """The one venue action of an order intent's answer."""
    (row,) = answered.result
    return row.result


async def assert_flat(session: HubSession) -> None:
    """Fails when an order of this tier rests, removing it first."""
    resting = [
        order for order in (await ask(session, Call.ORDERS_GET)).result if order.magic == MAGIC
    ]
    for order in resting:
        await ask(session, Call.CANCEL, symbol=order.symbol, magic=MAGIC, tickets=(order.ticket,))
    assert resting == []


@pytest.fixture
async def session():
    owner = Owner()
    hub_session = await connected(owner)
    yield hub_session, owner
    await hub_session.disconnect()


async def test_every_account_read_answers_as_its_row_types_it(session):
    hub_session, _ = session
    now = int(time.time())

    account = (await ask(hub_session, Call.ACCOUNT_INFO)).result
    status, body = await health(HUB_URL)
    assert status is HTTPStatus.OK and body["result"]["account"] is True
    terminal = (await ask(hub_session, Call.TERMINAL_INFO)).result
    symbols = (await ask(hub_session, Call.SYMBOLS_GET)).result
    positions = (await ask(hub_session, Call.POSITIONS_GET)).result
    orders = (await ask(hub_session, Call.ORDERS_GET)).result
    window = {"date_from": now - DAY_S, "date_to": now}
    history_orders = (await ask(hub_session, Call.HISTORY_ORDERS_GET, **window)).result
    history_deals = (await ask(hub_session, Call.HISTORY_DEALS_GET, **window)).result

    assert is_struct(account, "AccountInfo") and account.currency != ""
    assert isinstance(account.trade_allowed, bool)
    assert is_struct(terminal, "TerminalInfo") and terminal.connected is True
    assert terminal.maxbars > 0
    assert len(symbols) > 0 and all(is_struct(symbol, "SymbolListing") for symbol in symbols)
    listed = {symbol.name: symbol for symbol in symbols}
    assert type(symbols[0])._fields == binary.SYMBOL_LISTING.fields
    assert {"name", "trade_calc_mode", "trade_mode", "currency_base", "currency_profit"} <= set(
        type(symbols[0])._fields
    )
    assert SYMBOL in listed and listed[SYMBOL].currency_profit != ""
    assert all(is_struct(position, "TradePosition") for position in positions)
    assert all(is_struct(order, "TradeOrder") for order in orders)
    assert all(is_struct(order, "TradeOrder") for order in history_orders)
    assert all(is_struct(deal, "TradeDeal") for deal in history_deals)
    assert all(now - DAY_S - HOUR_S <= deal.time <= now + HOUR_S for deal in history_deals)
    _, roles = await observed_pending(
        HUB_URL,
        [
            ask(hub_session, Call.HISTORY_DEALS_GET, date_from=now - 30 * DAY_S, date_to=now)
            for _ in range(32)
        ],
    )
    assert ChartRole.ACCOUNT in roles
    assert ChartRole.SPAWNER not in roles


async def test_every_publisher_read_of_the_symbol_answers_as_its_row_types_it(session):
    hub_session, _ = session

    info = (await ask(hub_session, Call.SYMBOL_INFO, symbol=SYMBOL)).result
    tick = (await ask(hub_session, Call.SYMBOL_INFO_TICK, symbol=SYMBOL)).result

    assert is_struct(info, "SymbolInfo")
    assert (info.name, info.digits > 0) == (SYMBOL, True)
    assert isinstance(tick, calls.Tick)
    assert abs(tick.time_msc / 1000 - time.time()) < HOUR_S


async def test_a_tick_subscription_delivers_ticks_in_true_utc_within_a_minute(session):
    hub_session, owner = session

    await hub_session.subscribe(Subscription(Stream.TICKS, SYMBOL))
    frame = await with_chart_service(
        hub_session._config.ws_url,
        owner.first(lambda frame: isinstance(frame, binary.Ticks), 60),
    )
    received = time.time()

    assert frame.symbol == SYMBOL and len(frame.ticks) > 0
    assert abs(max(tick["time_msc"] for tick in frame.ticks) / 1000 - received) < 60


async def test_an_m1_bar_subscription_delivers_a_closed_bar_in_true_utc_within_two_minutes(
    session,
):
    hub_session, owner = session

    await hub_session.subscribe(Subscription(Stream.BARS, SYMBOL, Series.M1))
    frame = await with_chart_service(
        hub_session._config.ws_url,
        owner.first(lambda frame: isinstance(frame, binary.Bar), 120),
    )
    received = time.time()

    assert (frame.symbol, frame.series) == (SYMBOL, Series.M1)
    assert frame.bar["time_close"] - frame.bar["time"] == 60
    assert abs(received - frame.bar["time_close"]) < 120


async def test_a_refused_order_answers_sent_its_verdict_arrives_and_a_new_connect_replays_it_once(
    session,
):
    watcher, watched = session
    await watcher.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    sent = Owner()
    sender = await connected(sent)
    try:
        info = (await ask(sender, Call.SYMBOL_INFO, symbol=SYMBOL)).result
        tick = (await ask(sender, Call.SYMBOL_INFO_TICK, symbol=SYMBOL)).result

        answered = await ask(sender, Call.SUBMIT, **refused_order(info, tick.bid / 2))
        request_id = sent_row(answered)["request_id"]
        assert (sent_row(answered)["retcode"], request_id > 0) == (
            mirror.TRADE_RETCODE_PLACED,
            True,
        )

        def verdict(frame) -> bool:
            return (
                isinstance(frame, binary.TradeTransaction)
                and frame.transaction["type"] == TransactionType.REQUEST
                and frame.result["request_id"] == request_id
            )

        live = await watched.first(verdict, 30)
        await sender.disconnect()
        await sender.connect()
        replayed = await sent.first(verdict, 30)
        await sender.disconnect()
        await sender.connect()
        await asyncio.sleep(5)

        assert live.result["retcode"] not in _SETTLED
        assert replayed == live
        assert [frame for frame in sent.frames if verdict(frame)] == [replayed]
    finally:
        await assert_flat(sender)
        await sender.disconnect()


async def test_a_deal_read_by_its_ticket_answers_that_deal(session):
    hub_session, _ = session
    now = int(time.time())
    window = {"date_from": now - HISTORY_DAYS * DAY_S, "date_to": now}
    deals = (await ask(hub_session, Call.HISTORY_DEALS_GET, **window)).result
    if not deals:
        pytest.skip(f"the account's last {HISTORY_DAYS} days hold no deal")

    by_ticket = (await ask(hub_session, Call.HISTORY_DEALS_GET, ticket=deals[-1].ticket)).result

    assert by_ticket == (deals[-1],)


async def test_a_cold_m1_window_a_week_back_answers_its_bars_and_the_m1_floor(session):
    hub_session, _ = session
    start = int(time.time()) - 7 * DAY_S
    end = start + DAY_S

    bars = await m1_bars(hub_session, start, end)
    held = await ranges(hub_session)

    assert len(bars) > 0
    assert np.all(bars["time"] % MINUTE_S == 0)
    assert np.all((bars["time_close"] >= start) & (bars["time_close"] <= end))
    assert Series.M1 in held.series


@pytest.fixture(scope="module")
def native_windows():
    prepared = os.environ.get("MT5_LIVE_PREPARED_DIR")
    if prepared is None:
        pytest.skip("MT5_LIVE_PREPARED_DIR is not set")
    directory = Path(prepared)
    recorded = json.loads((directory / "provenance.json").read_text())
    assert recorded["symbol"] == prepare_live.SYMBOL
    for capture, files in recorded["captures"].items():
        for name, digest in files.items():
            assert hashlib.sha256((directory / capture / name).read_bytes()).hexdigest() == digest
    return directory, recorded


@pytest.mark.parametrize("window", ["five-days", "minute-1424"])
async def test_each_history_minute_is_admitted_against_its_m1_bar(session, native_windows, window):
    _directory, recorded = native_windows
    symbol = recorded["symbol"]
    began = recorded["windows"][window]["start_utc"]
    ended = recorded["windows"][window]["end_utc_exclusive"]
    hub_session, _ = session
    info = (await ask(hub_session, Call.SYMBOL_INFO, symbol=symbol)).result
    for day in range(began, ended, DAY_S):
        until = min(day + DAY_S, ended)
        bars = (
            await synced(
                hub_session,
                Call.COPY_RATES_RANGE,
                symbol=symbol,
                timeframe=mirror.TIMEFRAME_M1,
                date_from=(day + MINUTE_S) * NS,
                date_to=until * NS,
            )
        ).result
        answer = await synced(
            hub_session,
            Call.COPY_TICKS_RANGE,
            symbol=symbol,
            date_from=day * NS,
            date_to=until * NS - 1,
            flags=mirror.COPY_TICKS_ALL,
        )
        assert answer.served_through == until * NS - 1
        ticks = answer.result
        assert np.all(ticks["time_msc"][1:] >= ticks["time_msc"][:-1])
        assert set(ticks["time_msc"] // 60000 * 60) <= set(bars["time"])
        moving = None
        for bar in bars:
            opened = int(bar["time"])
            moved = oracle.sign(float(bar["close"]) - float(bar["open"]))
            if moved:
                moving = moved
            rows = ticks[
                (ticks["time_msc"] >= opened * 1000) & (ticks["time_msc"] < (opened + 60) * 1000)
            ]
            if opened in answer.generated_minutes:
                if moved or moving is not None:
                    direction = moved if moved else -moving
                    assert minute_quotes(ticks, opened, info.digits) == generated_quotes(
                        bar, direction, info.digits
                    )
            else:
                assert len(rows) > 0
                assert np.all((rows["bid"] >= bar["low"]) & (rows["bid"] <= bar["high"]))
                assert rows["bid"][0] == bar["open"] and rows["bid"][-1] == bar["close"]
                assert np.count_nonzero(rows["flags"] & mirror.TICK_FLAG_BID) == bar["tick_volume"]


async def test_ranges_floors_are_available_in_window_reads(session):
    hub_session, _ = session

    held = await ranges(hub_session)
    m1 = held.series[Series.M1].floor
    ticks = held.series[Series.TICKS].floor
    bars = await m1_bars(hub_session, m1, m1 + DAY_S)
    logger.info("%s: the M1 floor %s, the ticks floor %s", SYMBOL, _iso(m1), _iso(ticks))

    assert set(held.series) == set(BAR_TIMEFRAME) | {Series.TICKS}
    assert int(bars["time_close"][0]) == m1
    assert ticks >= m1 - MINUTE_S


async def test_a_day_of_m1_bars_in_the_daily_lead_in_answers_empty(session):
    hub_session, _ = session
    held = await ranges(hub_session)
    d1, m1 = held.series[Series.D1].floor, held.series[Series.M1].floor
    if d1 + DAY_S > m1:
        pytest.skip(
            f"{SYMBOL}: the D1 floor {_iso(d1)} leaves no day before the M1 floor {_iso(m1)}"
        )

    bars = await m1_bars(hub_session, d1, d1 + DAY_S - 1)

    assert len(bars) == 0


async def test_a_day_of_ticks_from_the_ticks_floor_begins_in_that_floors_minute(session):
    hub_session, _ = session
    floor = (await ranges(hub_session)).series[Series.TICKS].floor

    ticks = await info_ticks(hub_session, floor * NS, (floor + DAY_S) * NS - 1)

    assert len(ticks) > 0
    assert int(ticks["time_msc"][0]) // 60_000 == floor // MINUTE_S


async def test_a_window_starting_after_the_terminals_time_raises_invalid_window(session):
    hub_session, _ = session
    now = int(time.time())

    with pytest.raises(InvalidWindow):
        await synced(
            hub_session,
            Call.COPY_RATES_RANGE,
            symbol=SYMBOL,
            timeframe=mirror.TIMEFRAME_M1,
            date_from=(now + DAY_S) * NS,
            date_to=(now + 2 * DAY_S) * NS,
        )


async def capped() -> HubSession:
    try:
        return await connected(Owner(), CAPPED_HUB_URL)
    except WebSocketClientError as exc:
        pytest.fail(f"no hub answers at {CAPPED_HUB_URL}: {exc}")


async def test_the_one_window_over_the_span_cap_a_capped_frame_allows_answers_whole_as_in_thirds():
    hub_session = await capped()
    try:
        maxbars = (await ask(hub_session, Call.TERMINAL_INFO)).result.maxbars
        floor = (await ranges(hub_session)).series[Series.M1].floor
        # The floor names the first available close.
        began = int(time.time())
        whole = await m1_bars(hub_session, floor, began)
        cuts = [floor + (began - floor) * third // 3 for third in range(4)]
        thirds = []
        for k in range(2):
            thirds.append(await m1_bars(hub_session, cuts[k], cuts[k + 1] - 1))
        thirds.append(await m1_bars(hub_session, cuts[2], began))
        joined = np.concatenate(thirds)
    finally:
        await hub_session.disconnect()

    # The forming bar, bars arriving between reads, and the floor sliding a bar a minute between
    # them fall outside the comparison.
    first = max(int(whole["time"][0]), int(joined["time"][0]))

    def stable(rows: np.ndarray) -> np.ndarray:
        return rows[(rows["time"] >= first) & (rows["time"] < began - STABLE_S)]

    assert len(whole) >= maxbars - 11
    assert np.all(np.diff(whole["time"]) > 0)
    assert np.all(np.diff(joined["time"]) > 0)
    assert len(stable(whole)) > 0
    assert np.array_equal(stable(whole), stable(joined))


async def test_a_tick_window_one_day_wide_a_month_back_answers_its_ticks_in_time_order(session):
    hub_session, _ = session
    start = int(time.time()) - 30 * DAY_S
    end = start + DAY_S

    ticks = (
        await synced(
            hub_session,
            Call.COPY_TICKS_RANGE,
            symbol=SYMBOL,
            date_from=(start) * NS,
            date_to=(end) * NS,
            flags=mirror.COPY_TICKS_INFO,
        )
    ).result

    assert len(ticks) > 0
    assert np.all(np.diff(ticks["time_msc"]) >= 0)
    assert np.all((ticks["time_msc"] >= start * 1000) & (ticks["time_msc"] <= end * 1000))


async def test_a_week_of_ticks_answers_within_five_minutes_while_the_publishers_reads_stay_quick(
    session,
):
    hub_session, _ = session
    await ask(hub_session, Call.SYMBOL_INFO_TICK, symbol=SYMBOL)
    end = int(time.time()) - 30 * DAY_S
    week = asyncio.create_task(
        synced(
            hub_session,
            Call.COPY_TICKS_RANGE,
            symbol=SYMBOL,
            date_from=(end - 7 * DAY_S) * NS,
            date_to=(end) * NS,
            flags=mirror.COPY_TICKS_INFO,
        )
    )
    durations = []
    # The publisher's own reads, every second, for as long as the week syncs and streams.
    while not week.done():
        asked = time.monotonic()
        await hub_session.request(Call.SYMBOL_INFO_TICK, symbol=SYMBOL)
        took = time.monotonic() - asked
        durations.append(took)
        logger.info("symbol_info_tick %d during the week's read took %.3f s", len(durations), took)
        await asyncio.sleep(max(0.0, 1.0 - took))

    answered = week.result()

    logger.info(
        "the week answered %d ticks; %d reads, the slowest %.3f s",
        len(answered.result),
        len(durations),
        max(durations),
    )
    assert isinstance(answered, Answered)
    assert max(durations) <= TICK_READ_S


async def test_a_tickless_minute_from_the_spread_floor_on_holds_its_bars_generated_ticks(session):
    hub_session, _ = session
    m1 = (await ranges(hub_session)).series[Series.M1].floor
    digits = await symbol_digits(hub_session)
    day = await spread_day(hub_session, m1)
    if day is None:
        pytest.skip(f"{SYMBOL}: no M1 bar from the M1 floor to today records a spread")

    ticks = await info_ticks(hub_session, day * NS, (day + DAY_S) * NS - 1)
    bars = await m1_bars(hub_session, day + MINUTE_S, day + DAY_S)
    # The direction of a doji is resolved from the day's bars alone, so one before the day's first
    # non-doji is passed over.
    synthesised = None
    last = None
    for bar in bars:
        moved = int(np.sign(float(bar["close"]) - float(bar["open"])))
        if moved != 0:
            last = moved
        direction = moved or (-last if last is not None else 0)
        volume = int(bar["tick_volume"])
        if (
            synthesised is None
            and direction != 0
            and at_the_generators_offsets(minute_times(ticks, bar), int(bar["time"]), (volume,))
        ):
            synthesised = (bar, direction)
    if synthesised is None:
        pytest.skip(f"{SYMBOL}: no minute of {_iso(day)} holds the generator's stamps")
    bar, direction = synthesised

    assert minute_quotes(ticks, int(bar["time"]), digits) == generated_quotes(
        bar, direction, digits
    )


async def test_execution_answers_a_command_without_waiting_for_a_publisher(session):
    hub_session, _ = session
    symbols = (await ask(hub_session, Call.SYMBOLS_GET)).result
    candidates = [
        symbol
        for symbol in symbols
        if symbol.name != SYMBOL
        and symbol.trade_mode == mirror.SYMBOL_TRADE_MODE_FULL
        and symbol.volume_min > 0
    ][:UNSERVED_CANDIDATES]
    try:
        assert candidates, "the login needs a fully tradable symbol"
        answered = await hub_session.submit(**refused_order(candidates[0], candidates[0].point))
        assert len(answered.result) == 1
        assert sent_row(answered)["retcode"] > 0
    finally:
        await assert_flat(hub_session)


async def test_sessions_commanding_at_once_each_hear_their_answer_then_their_verdict(session):
    watcher, _ = session
    info = (await ask(watcher, Call.SYMBOL_INFO, symbol=SYMBOL)).result
    tick = (await ask(watcher, Call.SYMBOL_INFO_TICK, symbol=SYMBOL)).result
    owners = [Stamped() for _ in range(SENDERS)]
    senders = [await connected(owner) for owner in owners]

    async def commanded(sender: HubSession, owner: Stamped) -> tuple[float, float]:
        """The time to the command's answer, and to its verdict, from when it was asked."""
        asked = time.monotonic()
        answered = await ask(sender, Call.SUBMIT, **refused_order(info, tick.bid / 2))
        answered_s = time.monotonic() - asked
        request_id = sent_row(answered)["request_id"]
        assert sent_row(answered)["retcode"] == mirror.TRADE_RETCODE_PLACED
        assert request_id > 0
        await owner.first(verdict_of(request_id), 30)
        return answered_s, owner.when(verdict_of(request_id)) - asked

    try:
        for sender in senders:
            await sender.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
        timings = await asyncio.gather(
            *(commanded(sender, owner) for sender, owner in zip(senders, owners, strict=True))
        )
        for name, durations in (
            ("answer", [answered for answered, _ in timings]),
            ("verdict", [verdict for _, verdict in timings]),
        ):
            p50, p95 = np.percentile(durations, [50, 95])
            print(f"{name}: p50 {p50:.3f} s, p95 {p95:.3f} s, max {max(durations):.3f} s")

        assert len(timings) == SENDERS
    finally:
        await assert_flat(watcher)
        for sender in senders:
            await sender.disconnect()
