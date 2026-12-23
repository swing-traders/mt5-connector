"""Result parts converted to true UTC, with history cut to its completed interval.

State: each request's window and the last bar open passed on, so a duplicate opening in a later
part is dropped.
"""

import dataclasses

import numpy as np

from mt5connector.server.encoding import bar_close, bar_closes
from mt5connector.server.hub_utc import WINDOWS, Conversion, _transaction
from mt5connector.server.repeated_hours import RepeatedHours
from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.broker_clock import BrokerClock
from mt5connector.server.wire.history_result import HistoryRows, NativeHistoryRows
from mt5connector.server.wire.history_wire import BAR_CLOSE, BAR_PERIOD_S, BARS, Series, bar_series

_HOUR_S = 3600
_BARS = np.dtype(list(BARS.dtype))


class Results:
    """One request's answer parts converted to true UTC as a consumer receives them: a range read's
    records reading into its window, and of two bars opening at one true-UTC second the first."""

    def __init__(
        self,
        row: calls.Row,
        arguments: dict[str, object],
        clock: BrokerClock,
        repeated_hours: RepeatedHours,
    ) -> None:
        self._row = row
        self._clock = clock
        self._repeated_hours = repeated_hours
        # The series of a bar read's timeframe.
        self.series: Series | None = None
        if row.shape is calls.Shape.RATES:
            self.series = bar_series(arguments["timeframe"])
        self._window: tuple[int, int] | None = None
        if row.call in WINDOWS:
            self._window = (arguments["date_from"], arguments["date_to"])
        self._last_open: int | None = None

    def part(self, value: object) -> object:
        """A part's results in true UTC."""
        conversion = Conversion(self._clock, self._repeated_hours)
        where = self._row.call.name.lower()
        if self._row.shape is calls.Shape.STRUCT:
            converted = conversion.record(self._row.layout.epochs, value, where)
        elif self._row.shape is calls.Shape.STRUCTS:
            converted = [
                conversion.record(self._row.layout.epochs, record, where) for record in value
            ]
        elif self._row.shape is calls.Shape.TICK:
            converted = conversion.record(mirror.TICKS.epochs, value, where)
        elif self._row.shape in (calls.Shape.TICKS, calls.Shape.RATES):
            converted = self._history(value, conversion)
        elif self._row.shape is calls.Shape.COMMAND_RESULTS:
            converted = [
                dataclasses.replace(
                    row,
                    request=conversion.record(
                        binary.TRADE_REQUEST.epochs, row.request, f"{where}.request"
                    ),
                )
                for row in value
            ]
        elif self._row.shape is calls.Shape.BRACKETS:
            converted = [
                holding
                | {
                    "position": conversion.record(
                        binary.BRACKET_POSITION.epochs, holding["position"], where
                    )
                }
                for holding in value
            ]
        else:
            converted = [_transaction(conversion, transaction, where) for transaction in value]
        return converted

    def _history(self, value: NativeHistoryRows, conversion: Conversion) -> HistoryRows:
        where = self._row.call.name.lower()
        sampled = conversion.utc(mirror.EpochUnit.SECONDS, value.sampled_at, where, "sampled_at")
        seconds, nanoseconds = divmod(value.served_through, 1_000_000_000)
        through = conversion.utc(mirror.EpochUnit.SECONDS, seconds, where, "served_through")
        through = through * 1_000_000_000 + nanoseconds
        generated = ()
        if self._row.shape is calls.Shape.TICKS:
            rows = conversion.rows(mirror.TICKS.epochs, value.rows, where)
            forming = value.sampled_at - value.sampled_at % 60
            cap = conversion.utc(mirror.EpochUnit.SECONDS, forming, where, "closed_minute")
            cap = cap * 1_000_000_000 - 1
            through = min(through, self._window[1], cap)
            stamps = rows["time_msc"].astype(object) * 1_000_000
            kept = (stamps >= self._window[0]) & (stamps <= through)
            rows = rows[kept]
            represented = set((value.rows["time_msc"][kept] // 60000 * 60).tolist())
            minutes = np.asarray(
                [minute for minute in value.generated_minutes if minute in represented],
                dtype=np.int64,
            )
            conversion._warn_hours(minutes, minutes, where, "generated_minute")
            generated = tuple(
                dict.fromkeys(int(minute) for minute in conversion.eras.to_utc(minutes))
            )
        else:
            period = BAR_PERIOD_S[self.series]
            origin = 3 * 86400 if self.series is Series.W1 else 0
            opened = value.sampled_at - (value.sampled_at - origin) % period - period
            # A skipped broker hour can map a natively closed bar into the UTC future.
            while bar_close(self._clock, self.series, opened) > sampled:
                opened -= period
            cap = bar_close(self._clock, self.series, opened) * 1_000_000_000
            through = min(through, self._window[1], cap)
            closes = bar_closes(conversion.eras, self.series, value.rows["time"])
            stamps = closes.astype(object) * 1_000_000_000
            kept = value.rows[(stamps >= self._window[0]) & (stamps <= through)]
            rows = self._bars(kept, conversion, where)
        return HistoryRows(rows, through, generated)

    def _bars(self, rates: np.ndarray, conversion: Conversion, where: str) -> np.ndarray:
        """The bars with their opens and closes in true UTC, of two opening at one true-UTC second
        the first."""
        opened = conversion.rows(mirror.RATES.epochs, rates, where)
        opens = opened["time"].astype(np.int64)
        kept = np.ones(len(opens), dtype=bool)
        kept[1:] = opens[1:] != opens[:-1]
        if len(opens) > 0 and self._last_open is not None:
            kept[0] = opens[0] != self._last_open
        dropped = rates["time"][~kept].astype(np.int64)
        _, firsts = np.unique(dropped // _HOUR_S, return_index=True)
        for position in sorted(firsts.tolist()):
            broker_open = int(dropped[position])
            self._repeated_hours.warn_dropped_bar(
                where, "time", broker_open, broker_open // _HOUR_S
            )
        if kept.any():
            self._last_open = int(opens[kept][-1])
        bars = np.zeros(int(kept.sum()), dtype=_BARS)
        for name in mirror.RATES.names:
            bars[name] = opened[name][kept]
        bars[BAR_CLOSE] = bar_closes(conversion.eras, self.series, rates["time"][kept])
        return bars
