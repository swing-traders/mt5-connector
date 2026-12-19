"""Exact-window history reads on a session, asked again while the hub defers them."""

from __future__ import annotations

from typing import TYPE_CHECKING

from mt5connector.wire import calls
from mt5connector.wire.history_wire import BAR_TIMEFRAME, TICK_FLAGS, Series, TickFlags

if TYPE_CHECKING:
    from mt5connector.client.hub import Answered, HubSession


async def bars(
    session: HubSession,
    symbol: str,
    series: Series,
    start_ns: int,
    end_ns: int,
) -> Answered:
    """Bars whose close lies in the exact inclusive UTC nanosecond window."""
    answered = await session.deferring(
        calls.Call.COPY_RATES_RANGE,
        symbol=symbol,
        timeframe=BAR_TIMEFRAME[series],
        date_from=start_ns,
        date_to=end_ns,
    )
    return answered


async def ticks(
    session: HubSession,
    symbol: str,
    start_ns: int,
    end_ns: int,
    flags: TickFlags = TickFlags.INFO,
) -> Answered:
    """Ticks whose own timestamp lies in the exact inclusive UTC nanosecond window."""
    answered = await session.deferring(
        calls.Call.COPY_TICKS_RANGE,
        symbol=symbol,
        date_from=start_ns,
        date_to=end_ns,
        flags=TICK_FLAGS[flags],
    )
    return answered


async def ranges(
    session: HubSession,
    symbol: str,
) -> calls.Ranges:
    """The terminal's MaxBars and the floors the hub holds for the symbol."""
    answered = await session.deferring(calls.Call.RANGES, symbol=symbol)
    return answered.result
