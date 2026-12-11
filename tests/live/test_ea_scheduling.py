"""Role scheduling on an explicitly owned throwaway terminal."""

import asyncio
import json
import time
from statistics import median

import pytest
from certification import (
    SAFETY_TIMEOUT_S,
    ProbeCommand,
    health,
    synced,
    until,
    with_chart_service,
)
from test_hub_certification import live as live
from test_hub_certification import subscribe, symbols_for, unsubscribe
from test_hub_certification import throwaway as throwaway
from test_hub_live import (
    DAY_S,
    HUB_URL,
    SYMBOL,
    Log,
    Stamped,
    ask,
    config,
    refused_order,
    verdict_of,
)

from functional.categories import Category
from mt5connector.client.hub import HubSession
from mt5connector.wire import binary, calls
from mt5connector.wire.history_wire import Series
from mt5connector.wire.push_wire import ChartRole, Stream, Subscription

pytestmark = pytest.mark.skipif(SYMBOL is None, reason="MT5_LIVE_HUB_SYMBOL is not set")

POLL_S = 0.016


class ObservedSession(HubSession):
    """A real session with a test-side record of every received wire frame."""

    def __init__(self):
        self.received = Stamped()
        super().__init__(
            config(HUB_URL), asyncio.get_running_loop(), self.received.on_frame, None, Log()
        )

    def _on_message(self, raw):
        frame = binary.decode(raw, binary.Sender.HUB)
        if isinstance(frame, binary.Answer | binary.Busy):
            self.received.on_frame(frame)
        super()._on_message(raw)


@pytest.fixture
async def observed():
    session = ObservedSession()
    await session.connect()
    try:
        yield session
    finally:
        await session.disconnect()


@pytest.mark.category(Category.SCHEDULING)
async def test_account_queue_streams_its_first_part_and_keeps_a_publisher_responsive(
    live, throwaway
):
    session, _ = live
    await subscribe(session, [SYMBOL])
    sessions = [ObservedSession() for _ in range(10)]
    await asyncio.gather(*(peer.connect() for peer in sessions))
    since = time.time()
    now = int(time.time())
    tasks = [
        asyncio.create_task(peer.request(call, **arguments))
        for peer in sessions
        for call, arguments in (
            (
                calls.Call.HISTORY_DEALS_GET,
                {"date_from": now - 90 * DAY_S, "date_to": now},
            ),
            (calls.Call.SYMBOLS_GET, {}),
        )
    ]
    try:
        while not all(task.done() for task in tasks):
            await session.request(calls.Call.SYMBOL_INFO_TICK, symbol=SYMBOL)
        answers = await asyncio.gather(*tasks)
        assert len(answers) == 20
        assert all(
            any(
                isinstance(frame, binary.Answer) and frame.error is None and frame.part == 0
                for frame in peer.received.frames
            )
            for peer in sessions
        )
        log = await throwaway.logs(since)
        assert "pong is overdue" not in log, log
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(peer.disconnect() for peer in sessions))
        await unsubscribe(session, [SYMBOL])


@pytest.mark.parametrize("cold_sibling", [False, True], ids=["alone", "cold-sibling"])
@pytest.mark.parametrize("reads_ahead", [0, 50], ids=["no-reads-ahead", "fifty-reads"])
@pytest.mark.category(Category.SCHEDULING)
async def test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict(
    live, observed, throwaway, cold_sibling, reads_ahead
):
    session, _ = live
    if not (await ask(observed, calls.Call.ACCOUNT_INFO)).result.trade_allowed:
        pytest.skip("venue-verdict scheduling requires the demo half")
    await subscribe(observed, [SYMBOL])
    info = (await ask(observed, calls.Call.SYMBOL_INFO, symbol=SYMBOL)).result
    await observed.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    cold = None
    sibling = None
    reads = []

    async def measure(count):
        samples = {"sent": [], "verdict": []}
        for _ in range(5):
            reads[:] = [
                asyncio.create_task(observed.request(calls.Call.SYMBOL_INFO_TICK, symbol=SYMBOL))
                for _ in range(count)
            ]
            await asyncio.sleep(0)
            began = time.monotonic()
            sent = await observed.submit(**refused_order(info, info.point))
            samples["sent"].append(time.monotonic() - began)
            matches = verdict_of(sent.result[0].result["request_id"])
            await observed.received.first(matches, 30)
            samples["verdict"].append(observed.received.when(matches) - began)
            await asyncio.gather(*reads)
        return samples

    try:
        baseline = await measure(0)
        if cold_sibling:
            sibling = (await symbols_for(session, 1, throwaway))[0]
            cold = asyncio.create_task(observed.subscribe(Subscription(Stream.TICKS, sibling)))
        loaded = await measure(reads_ahead)
        print(
            json.dumps(
                {
                    "baseline": baseline,
                    "loaded": loaded,
                    "reads_ahead": reads_ahead,
                    "cold_sibling": cold_sibling,
                }
            )
        )
        assert median(loaded["verdict"]) <= median(baseline["verdict"]) + POLL_S + 0.016
        assert median(loaded["sent"]) <= median(baseline["sent"]) + 0.016
    finally:
        if cold is not None:
            await asyncio.gather(cold, return_exceptions=True)
        for task in reads:
            task.cancel()
        await asyncio.gather(*reads, return_exceptions=True)
        await unsubscribe(observed, [SYMBOL, *([] if sibling is None else [sibling])])
        await observed.unsubscribe(Subscription(Stream.TRADE_TRANSACTIONS))


@pytest.mark.category(Category.SCHEDULING)
async def test_a_five_thousand_tick_burst_keeps_reads_ahead_of_the_remaining_pushes(
    observed, throwaway
):
    symbol = f"CB{time.monotonic_ns():x}"
    await throwaway.command(ProbeCommand.CREATE_EMPTY_HISTORY, symbol)
    holding = Subscription(Stream.BARS, symbol, Series.M1)
    reading = None
    paused = False
    try:
        # Hold the chart before seeding: deselecting a custom symbol discards its current quote.
        await observed.subscribe(holding)
        await with_chart_service(HUB_URL, synced(observed, calls.Call.SYMBOL_INFO, symbol=symbol))
        await throwaway.command(ProbeCommand.SEED_TICK, symbol)
        await subscribe(observed, [symbol])
        await observed.unsubscribe(holding)
        await throwaway.command(ProbeCommand.BURST_TICKS, symbol, pause_terminal=True)
        paused = True
        reading = asyncio.create_task(observed.request(calls.Call.SYMBOL_INFO_TICK, symbol=symbol))
        await until(
            lambda: health(HUB_URL),
            lambda result: any(
                row["role"] == ChartRole.PUBLISHER.value and row["symbol"] == symbol
                for row in result[1]["result"]["pending"]
            ),
            SAFETY_TIMEOUT_S,
            "the quote read queued before the terminal resumes",
        )
        await throwaway.resume_terminal()
        paused = False
        await asyncio.wait_for(reading, SAFETY_TIMEOUT_S)
        answered = max(
            index
            for index, frame in enumerate(observed.received.frames)
            if isinstance(frame, binary.Answer)
        )
        delivered = sum(
            len(frame.ticks)
            for frame in observed.received.frames[:answered]
            if isinstance(frame, binary.Ticks) and frame.symbol == symbol
        )
        assert delivered < 5000, "the quote was answered after the entire tick burst"

        async def burst():
            return [
                frame
                for frame in observed.received.frames
                if isinstance(frame, binary.Ticks) and frame.symbol == symbol
            ]

        frames = await until(
            burst,
            lambda received: sum(len(frame.ticks) for frame in received) >= 5000,
            SAFETY_TIMEOUT_S,
            "all ticks of the custom-symbol burst",
        )
        assert len(frames) >= 5
        assert all(len(frame.ticks) <= 1000 for frame in frames)
    finally:
        if paused:
            await throwaway.resume_terminal()
        if reading is not None:
            reading.cancel()
            await asyncio.gather(reading, return_exceptions=True)
        await unsubscribe(observed, [symbol])
        await observed.unsubscribe(holding)
