"""The NT data client of an MT5 terminal: its quote ticks, a mark at the mid of each, and its closed
venue bars pushed over the hub, and its history read, all on its connection's one hub session.

State: the symbols whose quotes and whose marks NT subscribes, which share one tick stream; per
venue bar type, the earliest close the next bar handed to NT may have, and from a reconnect until
the bars it missed are read back, the bars pushed since; and while connected, the instrument refresh
the config times."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.data.messages import (
    RequestBars,
    RequestData,
    RequestInstrument,
    RequestInstruments,
    RequestQuoteTicks,
    SubscribeBars,
    SubscribeData,
    SubscribeMarkPrices,
    SubscribeQuoteTicks,
    UnsubscribeBars,
    UnsubscribeData,
    UnsubscribeMarkPrices,
    UnsubscribeQuoteTicks,
)
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import ClientId

from mt5connector.client import history
from mt5connector.client.currencies import register_venue_currency
from mt5connector.client.errors import HubAnswerError, MT5InstrumentError, ServerUnreachable
from mt5connector.client.parsing import (
    InstrumentAny,
    mark_at_mid,
    quote_ticks_from_rows,
    venue_bar,
    venue_bars,
    venue_series,
)
from mt5connector.wire import binary, calls
from mt5connector.wire.history_wire import BAR_CLOSE
from mt5connector.wire.push_wire import Stream, Subscription

if TYPE_CHECKING:
    from mt5connector.client.config import MT5Config
    from mt5connector.client.connection import MT5Connection
    from mt5connector.client.providers import MT5InstrumentProvider

_CONSTRUCTION_BATCH = 10_000


@dataclass(eq=False)
class _Recovery:
    """A venue bar type's recovery from a reconnect."""

    held: list[dict] = field(default_factory=list)
    reading: bool = False


class MT5DataClient(LiveMarketDataClient):
    """Streams an MT5 terminal's market data into NautilusTrader over its connection's session."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        connection: MT5Connection,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: MT5InstrumentProvider,
        config: MT5Config,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(config.venue.value),
            venue=config.venue,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
        )
        self._conn = connection
        self._config = config
        self._provider = instrument_provider
        self._quote_symbols: set[str] = set()
        self._mark_symbols: set[str] = set()
        self._next_closes: dict[BarType, int] = {}
        self._recoveries: dict[BarType, _Recovery] = {}
        self._read_backs: set[asyncio.Task] = set()
        # The task NT runs `_connect` as, while it runs, for a disconnect to end.
        self._connecting: asyncio.Task | None = None
        # Whether the connection hands this client its frames: from a completed connect on.
        self._attached = False
        self._update_instruments_task: asyncio.Task | None = None

    async def _connect(self) -> None:
        """Loads what the instrument provider's config names, hands NT every instrument the provider
        holds, takes the connection's tick and bar frames, subscribes every stream NT subscribed
        before and starts the config's instrument refresh; raises MT5ConfigError for a config that
        names nothing to load."""
        self._connecting = asyncio.current_task()
        try:
            self._conn.ensure_connected()
            await self._provider.initialize()
            instruments = self._provider.list_all()
            _register_settlement(instruments)
            for instrument in instruments:
                self._handle_data(instrument)
                self._log.info(f"MT5DataClient: loaded instrument {instrument.raw_symbol}")
            self._conn.attach_market(self._on_push_frame, self._on_push_reconnect)
            try:
                for subscription in self._streams():
                    await self._conn.session.subscribe(subscription)
            except BaseException:
                self._conn.detach_market()
                raise
            self._attached = True
            self._log.info(
                f"MT5DataClient: connected, the hub session at {self._config.ws_display_url}"
            )
            if self._config.update_instruments_interval_mins is not None:
                self._update_instruments_task = self.create_task(
                    self._update_instruments(self._config.update_instruments_interval_mins)
                )
        finally:
            self._connecting = None

    async def _disconnect(self) -> None:
        """Ends a connect still under way, else unsubscribes this client's streams from the shared
        session and stops taking its frames, the session itself staying connected; what NT
        subscribes stays wanted for the next connect. Raises RuntimeError on a client never
        connected."""
        for task in self._read_backs:
            task.cancel()
        self._recoveries.clear()
        if self._update_instruments_task is not None:
            self._update_instruments_task.cancel()
            self._update_instruments_task = None
        if self._connecting is not None:
            self._connecting.cancel()
            try:
                await self._connecting
            except asyncio.CancelledError:
                pass
        elif self._attached:
            for subscription in self._streams():
                await self._conn.session.unsubscribe(subscription)
            self._conn.detach_market()
            self._attached = False
        else:
            raise RuntimeError("MT5DataClient: not connected")
        self._log.info("MT5DataClient: disconnected")

    def _streams(self) -> list[Subscription]:
        """Every stream NT has this client subscribed: a tick stream per symbol quoted or marked,
        and each venue bar type's series, once each."""
        streams = [
            Subscription(Stream.TICKS, symbol)
            for symbol in sorted(self._quote_symbols | self._mark_symbols)
        ]
        for bar_type in self._next_closes:
            subscription = _bar_subscription(bar_type)
            if subscription not in streams:
                streams.append(subscription)
        return streams

    async def _update_instruments(self, interval_mins: int) -> None:
        """Reloads the instruments every `interval_mins`."""
        while True:
            await asyncio.sleep(interval_mins * 60)
            await self._reload_instruments()

    async def _reload_instruments(self) -> None:
        """Reloads what the instrument provider's config names, re-deriving each fee at the current
        mid, and hands NT every instrument the provider holds; a failed reload is logged and the
        previous definitions stand."""
        try:
            await self._provider.initialize(reload=True)
        except Exception as exc:
            self._log.error(f"MT5DataClient: the instrument reload failed: {exc!r}")
        else:
            instruments = self._provider.list_all()
            _register_settlement(instruments)
            for instrument in instruments:
                self._handle_data(instrument)

    # ── Quotes and marks ──────────────────────────────────────────────────────

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        symbol = command.instrument_id.symbol.value
        self._quote_symbols.add(symbol)
        await self._conn.session.subscribe(Subscription(Stream.TICKS, symbol))

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        symbol = command.instrument_id.symbol.value
        self._quote_symbols.discard(symbol)
        if symbol not in self._mark_symbols:
            await self._conn.session.unsubscribe(Subscription(Stream.TICKS, symbol))

    async def _subscribe_mark_prices(self, command: SubscribeMarkPrices) -> None:
        symbol = command.instrument_id.symbol.value
        self._mark_symbols.add(symbol)
        await self._conn.session.subscribe(Subscription(Stream.TICKS, symbol))

    async def _unsubscribe_mark_prices(self, command: UnsubscribeMarkPrices) -> None:
        symbol = command.instrument_id.symbol.value
        self._mark_symbols.discard(symbol)
        if symbol not in self._quote_symbols:
            await self._conn.session.unsubscribe(Subscription(Stream.TICKS, symbol))

    # ── Venue bars ────────────────────────────────────────────────────────────

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        """Subscribes a venue bar type's series; a bar that closed before the subscription is the
        history's to serve."""
        subscription = _bar_subscription(command.bar_type)
        self._next_closes[command.bar_type] = self._clock.timestamp_ns() // 1_000_000_000 + 1
        await self._conn.session.subscribe(subscription)

    async def _unsubscribe_bars(self, command: UnsubscribeBars) -> None:
        subscription = _bar_subscription(command.bar_type)
        self._next_closes.pop(command.bar_type, None)
        self._recoveries.pop(command.bar_type, None)
        if subscription not in {_bar_subscription(bar_type) for bar_type in self._next_closes}:
            await self._conn.session.unsubscribe(subscription)

    # ── The hub session ──────────────────────────────────────────────────────

    def _on_push_frame(self, frame: object) -> None:
        """Hands NT each pushed tick as a quote tick and a mark at its mid, and a pushed bar as the
        venue bar of every bar type subscribed to its series."""
        if isinstance(frame, binary.Ticks):
            instrument = self._instrument(frame.symbol)
            for quote in quote_ticks_from_rows(frame.ticks, instrument, self._clock.timestamp_ns()):
                self._handle_data(quote)
                self._handle_data(mark_at_mid(quote))
        elif isinstance(frame, binary.Bar):
            pushed = Subscription(Stream.BARS, frame.symbol, frame.series)
            for bar_type in list(self._next_closes):
                if _bar_subscription(bar_type) == pushed:
                    self._on_pushed_bar(bar_type, frame.bar)
        else:
            raise ValueError(f"a {type(frame).__name__} frame on the data channel")

    def _on_pushed_bar(self, bar_type: BarType, frame: dict) -> None:
        """Hands NT a pushed bar, or holds it while the bar type recovers from a reconnect; the
        first bar pushed after the reconnect starts the read of the bars missed before it."""
        recovery = self._recoveries.get(bar_type)
        if recovery is None:
            self._emit_bar(bar_type, frame)
        else:
            recovery.held.append(frame)
            if not recovery.reading:
                recovery.reading = True
                task = self._loop.create_task(
                    self._read_back(bar_type, recovery, int(frame["time"]))
                )
                self._read_backs.add(task)
                task.add_done_callback(self._read_backs.discard)

    def _emit_bar(self, bar_type: BarType, rates) -> None:
        """Hands NT a venue bar of `bar_type` unless one closing at or after its close was handed
        already, or it closed before the subscription."""
        next_close = self._next_closes.get(bar_type)
        closed = int(rates[BAR_CLOSE])
        if next_close is not None and closed >= next_close:
            instrument = self._instrument(bar_type.instrument_id.symbol.value)
            self._handle_data(venue_bar(rates, bar_type, instrument))
            self._next_closes[bar_type] = closed + 1

    def _on_push_reconnect(self) -> None:
        """Starts every venue bar type's recovery before the channel subscribes it again, keeping
        the bars an earlier recovery still holds: the hub may restore a subscription only after a
        bar has closed, so the first bar pushed afterwards is what bounds the bars missed."""
        for bar_type in self._next_closes:
            earlier = self._recoveries.get(bar_type)
            if earlier is None:
                self._recoveries[bar_type] = _Recovery()
            else:
                self._recoveries[bar_type] = _Recovery(held=earlier.held)

    async def _read_back(self, bar_type: BarType, recovery: _Recovery, pushed_open: int) -> None:
        """Reads once the bars of `bar_type` closing from the next one owed until `pushed_open`, the
        open of the first pushed after the reconnect, and hands NT them and then the bars the
        recovery holds — unless a later reconnect superseded the recovery, whose own read covers
        them all."""
        # None once NT unsubscribes the bar type.
        first_close = self._next_closes.get(bar_type)
        rows = ()
        try:
            if first_close is not None and first_close <= pushed_open:
                rows = await self._missed_bars(bar_type, first_close, pushed_open)
        finally:
            if self._recoveries.get(bar_type) is recovery:
                del self._recoveries[bar_type]
                for row in rows:
                    self._emit_bar(bar_type, row)
                for frame in recovery.held:
                    self._emit_bar(bar_type, frame)

    async def _missed_bars(self, bar_type: BarType, first_close: int, last_close: int):
        """The bars of `bar_type` closing from `first_close` through `last_close` as the history
        serves them; none, with an error logged, when the hub fails the read or its answer is lost
        or undecodable."""
        series = _bar_subscription(bar_type).timeframe
        symbol = bar_type.instrument_id.symbol.value
        first_open, last_open = history.opens_closing(series, first_close, last_close)
        try:
            rows = await history.bars(
                self._conn.session,
                symbol,
                series,
                first_open,
                last_open,
                source=calls.Source.TERMINAL,
            )
        except (HubAnswerError, ServerUnreachable) as exc:
            self._log.error(
                f"MT5DataClient: {bar_type} bars closing {_iso(first_close)}..{_iso(last_close)} "
                f"not read back: {exc}"
            )
            return ()
        else:
            return history.closing(rows, first_close, last_close)

    def _instrument(self, symbol: str) -> InstrumentAny:
        """The loaded instrument of a venue symbol; raises MT5InstrumentError for one the provider
        has not loaded."""
        instrument = self._provider.get_instrument(symbol)
        if instrument is None:
            raise MT5InstrumentError(f"{symbol} is not loaded")
        return instrument

    # ── What the venue does not have ──────────────────────────────────────────

    async def _subscribe(self, command: SubscribeData) -> None:
        pass

    async def _unsubscribe(self, command: UnsubscribeData) -> None:
        pass

    async def _subscribe_instruments(self, command) -> None:
        pass

    async def _subscribe_instrument(self, command) -> None:
        pass

    async def _subscribe_order_book_deltas(self, command) -> None:
        self._log.warning("MT5 does not support order book data")

    async def _subscribe_order_book_depth(self, command) -> None:
        self._log.warning("MT5 does not support order book data")

    async def _subscribe_trade_ticks(self, command) -> None:
        self._log.warning("MT5 does not provide individual trade ticks")

    async def _subscribe_index_prices(self, command) -> None:
        pass

    async def _subscribe_funding_rates(self, command) -> None:
        self._log.warning("MT5 does not provide funding rates")

    async def _subscribe_instrument_status(self, command) -> None:
        pass

    async def _subscribe_instrument_close(self, command) -> None:
        pass

    async def _unsubscribe_instruments(self, command) -> None:
        pass

    async def _unsubscribe_instrument(self, command) -> None:
        pass

    async def _unsubscribe_order_book_deltas(self, command) -> None:
        pass

    async def _unsubscribe_order_book_depth(self, command) -> None:
        pass

    async def _unsubscribe_trade_ticks(self, command) -> None:
        pass

    async def _unsubscribe_index_prices(self, command) -> None:
        pass

    async def _unsubscribe_funding_rates(self, command) -> None:
        pass

    async def _unsubscribe_instrument_status(self, command) -> None:
        pass

    async def _unsubscribe_instrument_close(self, command) -> None:
        pass

    # ── History ───────────────────────────────────────────────────────────────

    async def _request(self, request: RequestData) -> None:
        pass

    async def _request_instrument(self, request: RequestInstrument) -> None:
        await self._provider.load_ids_async([request.instrument_id])
        instrument = self._instrument(request.instrument_id.symbol.value)
        _register_settlement([instrument])
        self._handle_instrument(instrument, request.id, request.start, request.end, request.params)

    async def _request_instruments(self, request: RequestInstruments) -> None:
        await self._provider.load_all_async()
        instruments = self._provider.list_all()
        _register_settlement(instruments)
        self._handle_instruments(
            self._config.venue, instruments, request.id, request.start, request.end, request.params
        )

    async def _request_quote_ticks(self, request: RequestQuoteTicks) -> None:
        symbol = request.instrument_id.symbol.value
        instrument = self._instrument(symbol)
        self._conn.ensure_connected()
        start = _epoch_s(request.start)
        end = self._end_s(request.end)
        try:
            rows = await history.ticks(
                self._conn.session, symbol, start, end, source=calls.Source.TERMINAL
            )
        except (HubAnswerError, ServerUnreachable) as exc:
            self._log.error(
                f"MT5DataClient: ticks for {symbol} {_iso(start)}..{_iso(end)} failed: {exc}"
            )
        else:
            ticks = []
            for start in range(0, len(rows), _CONSTRUCTION_BATCH):
                if start:
                    await asyncio.sleep(0)
                ticks.extend(
                    quote_ticks_from_rows(
                        rows[start : start + _CONSTRUCTION_BATCH], instrument, time.time_ns()
                    )
                )
            self._handle_quote_ticks(
                instrument.id, ticks, request.id, request.start, request.end, request.params
            )
            self._log.debug(f"MT5DataClient: delivered {len(ticks):,} ticks for {symbol}")

    async def _request_bars(self, request: RequestBars) -> None:
        """Hands NT the venue bars of the bar type requested; raises ValueError for a step the
        terminal has no timeframe for."""
        symbol = request.bar_type.instrument_id.symbol.value
        series = venue_series(request.bar_type)
        instrument = self._instrument(symbol)
        self._conn.ensure_connected()
        # The request names closes; the hub serves bars by their open.
        first_close = _epoch_s(request.start)
        last_close = self._end_s(request.end)
        first_open, last_open = history.opens_closing(series, first_close, last_close)
        try:
            rows = await history.bars(
                self._conn.session,
                symbol,
                series,
                first_open,
                last_open,
                source=calls.Source.TERMINAL,
            )
        except (HubAnswerError, ServerUnreachable) as exc:
            self._log.error(
                f"MT5DataClient: {request.bar_type} bars closing "
                f"{_iso(first_close)}..{_iso(last_close)} failed: {exc}"
            )
        else:
            rows = history.closing(rows, first_close, last_close)
            bars = []
            for start in range(0, len(rows), _CONSTRUCTION_BATCH):
                if start:
                    await asyncio.sleep(0)
                bars.extend(
                    venue_bars(
                        rows[start : start + _CONSTRUCTION_BATCH], request.bar_type, instrument
                    )
                )
            self._handle_bars(
                request.bar_type, bars, request.id, request.start, request.end, request.params
            )
            self._log.debug(f"MT5DataClient: delivered {len(bars):,} bars for {symbol}")

    def _end_s(self, end) -> int:
        """A request's end in epoch seconds; a request without one ends now."""
        if end is None:
            return self._clock.timestamp_ns() // 1_000_000_000
        else:
            return _epoch_s(end)

    async def _request_order_book_snapshot(self, request) -> None:
        self._log.warning("MT5 does not support order book snapshots")

    async def _request_trade_ticks(self, request) -> None:
        self._log.warning("MT5 does not provide individual trade ticks")

    async def _request_funding_rates(self, request) -> None:
        self._log.warning("MT5 does not provide funding rates")


def _bar_subscription(bar_type: BarType) -> Subscription:
    """The push stream of a venue bar type: its symbol's bars of the terminal's series."""
    return Subscription(Stream.BARS, bar_type.instrument_id.symbol.value, venue_series(bar_type))


def _epoch_s(value) -> int:
    """A request bound — a datetime, or epoch nanoseconds — in epoch seconds."""
    if hasattr(value, "timestamp"):
        return int(value.timestamp())
    else:
        return value // 1_000_000_000


def _iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat(timespec="seconds")


def _register_settlement(instruments: list[InstrumentAny]) -> None:
    """Registers each instrument's settlement currency over what NT holds: NT's cache registers it
    without overwriting, so a precision NT guessed for the code would stand."""
    for instrument in instruments:
        register_venue_currency(instrument.quote_currency)
