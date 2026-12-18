"""Queued writes and the spawner's selection of chart opens not yet handed to its socket."""

import asyncio
from dataclasses import dataclass
from typing import assert_never

from mt5connector.server.hub_requests import Pending
from mt5connector.server.wire import binary
from mt5connector.server.wire.push_wire import ChartRole


@dataclass
class Part:
    """An answer part whose completed write counts toward confirmation; cancellation drops it."""

    raw: bytes
    pending: Pending
    part: int
    dropped: bool = False


@dataclass
class Notice:
    """A busy notice whose remaining bound is measured when its write starts."""

    pending: Pending
    until: float
    dropped: bool = False


@dataclass
class Control:
    """A queued credit that cancellation can replace before its write starts."""

    pending: Pending
    frame: binary.Receipt | binary.Cancel


type Queued = bytes | Part | Notice | Control | binary.OpenChart | binary.CloseChart


class OutboundQueue(asyncio.Queue[Queued]):
    """Retains every unsent frame in the bounded population while choosing the next write."""

    def _get(self) -> Queued:
        first = super()._get()
        match first:
            case binary.OpenChart(chart_role=ChartRole.HISTORY):
                closes: set[str] = set()
                for frame in self._queue:
                    match frame:
                        case binary.CloseChart(symbol=symbol):
                            closes.add(symbol)
                        case binary.OpenChart(chart_role=ChartRole.PUBLISHER, symbol=symbol):
                            if symbol not in closes:
                                self._queue.remove(frame)
                                self._queue.appendleft(first)
                                return frame
                        case bytes() | Part() | Notice() | Control() | binary.OpenChart():
                            pass
                        case unreachable:
                            assert_never(unreachable)
            case bytes() | Part() | Notice() | Control() | binary.OpenChart() | binary.CloseChart():
                pass
            case unreachable:
                assert_never(unreachable)
        return first


@dataclass
class Outbound:
    """A connection's pending writes and the task that sends them."""

    queue: OutboundQueue
    sender: asyncio.Task
