"""The requests the hub has sent an EA and not yet settled, each under its deadline while its EA
produces it.

State: each pending request under the hub's own id, and under its consumer's id for it — the
consumer that asked it, none once that consumer left; the call it asks; the EA; its deadline and the
timer armed for it, none while a part of it awaits confirmation; how long a busy said its EA would
wait; the next answer part expected, the conversion its parts go through, its source and whether it
joined the symbol's first download; the part passed on and not yet confirmed, whether its write to
the consumer completed and whether the consumer's receipt arrived; whether its last part is passed
on; its part queued and not yet written, its busy notice queued and not yet sent, and its credit
queued to its EA and not yet written. A request
leaves on its last part's confirmation, on an error, on its deadline, on its cancellation and when
its EA leaves before its last part; whatever its EA sends for it after that is dropped with a
warning. Nothing is persisted."""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from mt5connector.server.hub_utc import Results
from mt5connector.server.wire import calls

logger = logging.getLogger(__name__)


@dataclass
class Pending:
    """A request sent to an EA and not yet settled."""

    hub_id: int
    consumer: object | None
    client_id: int
    served: calls.Row
    symbol: str | None
    ea: object
    results: Results
    deadline: float
    timer: asyncio.TimerHandle | None = None
    busy_until: float | None = None
    next_part: int = 0
    first_download: bool = False
    source: calls.Source = calls.Source.SERVER_SYNCED
    held: int | None = None
    written: bool = False
    received: bool = False
    produced: bool = False
    queued: object | None = None
    notice: object | None = None
    control: object | None = None


class Requests:
    """The pending requests, each settled once: by its last part's confirmation, an error, or on its
    deadline by `expire`."""

    def __init__(self, *, expire: Callable[[Pending], None]) -> None:
        self._expire = expire
        self._pending: dict[int, Pending] = {}
        self._asked: dict[tuple[object, int], Pending] = {}
        self._asked_by: dict[object, int] = {}
        self._next_id = calls.EA_BUSY_ID + 1

    def add(
        self,
        consumer: object,
        client_id: int,
        served: calls.Row,
        symbol: str | None,
        ea: object,
        results: Results,
    ) -> Pending:
        """Takes a request as pending under the next hub id, its deadline the one its served call
        waits under."""
        hub_id = self._next_id
        self._next_id += 1
        deadline = time.monotonic() + _deadline_s(served.wait)
        pending = Pending(hub_id, consumer, client_id, served, symbol, ea, results, deadline)
        self._pending[hub_id] = pending
        self._asked[(consumer, client_id)] = pending
        self._asked_by[consumer] = self._asked_by.get(consumer, 0) + 1
        self._arm(pending)
        return pending

    def get(self, ea: object, hub_id: int) -> Pending | None:
        """The pending request of this id that EA was sent and is still producing; None for any
        other."""
        pending = self._pending.get(hub_id)
        if pending is not None and pending.ea is ea and not pending.produced:
            return pending
        else:
            return None

    def asked(self, consumer: object, client_id: int) -> Pending | None:
        """The pending request the consumer asked under its id; None for any other."""
        return self._asked.get((consumer, client_id))

    def busy(self, pending: Pending, bound_s: float) -> None:
        """Moves a request's deadline to the busy's bound past now, with the margin, and holds its
        EA's keepalive tolerance to it."""
        pending.busy_until = time.monotonic() + bound_s + calls.BUSY_MARGIN_S
        pending.deadline = pending.busy_until
        self._arm(pending)

    def hold(self, pending: Pending, until: float) -> None:
        """Moves a request's deadline to the end of its EA's hold."""
        pending.deadline = until
        self._arm(pending)

    def release(self, pending: Pending) -> None:
        """Gives a request its served call's deadline counted from now; a busy it was given before
        no longer holds it."""
        pending.busy_until = None
        pending.deadline = time.monotonic() + _deadline_s(pending.served.wait)
        self._arm(pending)

    def suspend(self, pending: Pending) -> None:
        """Disarms a request's deadline while a part of it awaits confirmation; a busy it was given
        no longer holds its EA's keepalive."""
        pending.busy_until = None
        if pending.timer is not None:
            pending.timer.cancel()
            pending.timer = None

    def remove(self, pending: Pending) -> None:
        """Takes a request off the pending ones, its deadline disarmed."""
        if self._pending.pop(pending.hub_id, None) is not None:
            if self._asked.get((pending.consumer, pending.client_id)) is pending:
                del self._asked[(pending.consumer, pending.client_id)]
            if pending.consumer is not None:
                self._asked_by[pending.consumer] -= 1
                if self._asked_by[pending.consumer] == 0:
                    del self._asked_by[pending.consumer]
        if pending.timer is not None:
            pending.timer.cancel()

    def is_pending(self, pending: Pending) -> bool:
        return self._pending.get(pending.hub_id) is pending

    def asked_by(self, consumer: object) -> int:
        """How many of a consumer's requests are pending."""
        return self._asked_by.get(consumer, 0)

    def of_consumer(self, consumer: object) -> list[Pending]:
        return [pending for pending in self._pending.values() if pending.consumer is consumer]

    def consumer_left(self, consumer: object) -> None:
        """Keeps a leaving consumer's requests still pending on their EAs with no one to answer."""
        self._asked_by.pop(consumer, None)
        for pending in self._pending.values():
            if pending.consumer is consumer:
                del self._asked[(consumer, pending.client_id)]
                pending.consumer = None

    def of_ea(self, ea: object) -> list[Pending]:
        """The requests the EA is still producing."""
        return [
            pending
            for pending in self._pending.values()
            if pending.ea is ea and not pending.produced
        ]

    def busy_until(self, ea: object) -> float | None:
        """The latest a busy request of this EA may still wait; None while it has none."""
        bounds = [
            pending.busy_until
            for pending in self._pending.values()
            if pending.ea is ea and pending.busy_until is not None
        ]
        return max(bounds, default=None)

    def all(self) -> list[Pending]:
        return list(self._pending.values())

    def _arm(self, pending: Pending) -> None:
        if pending.timer is not None:
            pending.timer.cancel()
        delay = max(pending.deadline - time.monotonic(), 0.0)
        pending.timer = asyncio.get_running_loop().call_later(delay, self._expired, pending)

    def _expired(self, pending: Pending) -> None:
        if self._pending.get(pending.hub_id) is pending:
            self.remove(pending)
            self._expire(pending)


def _deadline_s(wait: calls.Wait) -> float:
    """How long a request of a call that waits so may go unanswered."""
    if wait is calls.Wait.READ:
        return calls.READ_DEADLINE_S
    elif wait is calls.Wait.COMMAND:
        return calls.COMMAND_DEADLINE_S
    else:
        return calls.HISTORY_BUSY_S
