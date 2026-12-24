"""Bracket intents with NT's events applied as its event queue applies them: only after the client's
handler that emitted them has returned, so an exit whose request has gone out can still read
initialized in the cache."""

import asyncio

import exec_harness
import pytest
from nautilus_trader.model.enums import OrderStatus
from test_bracket_expectation import at, expectation, intents, rejected
from test_execution_exits import connected, sent_requests, stop, submit_command, target

from mt5connector.wire import mirror


class _EventQueue:
    """NT's engine behind its event queue: each event the client emits recorded at once, and applied
    to the cache only when `applied` runs."""

    def __init__(self):
        self.pending = []
        self.apply = None

    def engine(self, ledger: list, cache):
        self.apply = _APPLYING([], cache)

        def process(event):
            ledger.append(event)
            self.pending.append(event)

        return process

    def applied(self) -> None:
        while self.pending:
            self.apply(self.pending.pop(0))

    async def handled(self, h, *commands) -> None:
        """Hands the client each submit as the engine does, its own task each, every order already
        cached; applies what they emitted once every handler has returned."""
        loop = asyncio.get_running_loop()
        await asyncio.gather(*(loop.create_task(h.client._submit_order(c)) for c in commands))
        self.applied()


_APPLYING = exec_harness.applying


@pytest.fixture
def queue(monkeypatch):
    events = _EventQueue()
    monkeypatch.setattr(exec_harness, "applying", events.engine)
    return events


async def test_an_entrys_stop_and_target_cached_together_are_both_sent_the_target_stating_the_stop(
    exec_venue, queue
):
    h = await connected(exec_venue)
    queue.applied()
    at(h)

    await queue.handled(h, submit_command(h, stop(h)), submit_command(h, target(h)))

    first, second = intents(h)
    assert len(sent_requests(h)) == 2
    assert [expectation(first), expectation(second)] == [
        (0.0, 0.0, 1.08, 0.0),
        (1.08, 0.0, 1.08, 1.1),
    ]
    assert rejected(h) == []


async def test_a_sent_stop_the_cache_shows_rejected_is_not_stated_by_the_next_request(
    exec_venue, queue
):
    h = await connected(exec_venue)
    queue.applied()
    at(h)
    stop_order = stop(h)
    await queue.handled(h, submit_command(h, stop_order))
    await h.verdict(mirror.TRADE_RETCODE_INVALID_STOPS, comment="Invalid stops")
    queue.applied()

    await queue.handled(h, submit_command(h, target(h)))

    assert stop_order.status == OrderStatus.REJECTED
    assert expectation(intents(h)[1]) == (0.0, 0.0, 0.0, 1.1)
    assert len(sent_requests(h)) == 2
