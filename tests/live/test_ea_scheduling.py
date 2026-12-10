"""Role scheduling and capacity on an explicitly owned throwaway terminal."""

import asyncio
import json
import time
from contextlib import asynccontextmanager
from http import HTTPStatus
from statistics import median

import pytest
from certification import (
    SAFETY_TIMEOUT_S,
    ProbeCommand,
    chart_service,
    health,
    listed_charts,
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
from mt5connector.client.errors import EaError
from mt5connector.client.hub import HubSession
from mt5connector.wire import binary, calls
from mt5connector.wire.push_wire import ChartRole, CommandKind, CommandSide, Stream, Subscription

pytestmark = pytest.mark.skipif(SYMBOL is None, reason="MT5_LIVE_HUB_SYMBOL is not set")

POLL_S = 0.016
STARVATION_S = 5 * 60
CHART_SETUP_S = 1200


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


@asynccontextmanager
async def loaded_charts(session, control, publishers):
    symbols = await symbols_for(session, publishers + 11, control)
    held = symbols[:publishers]
    try:
        await subscribe(session, held)

        async def charts():
            status, body = await health(HUB_URL)
            assert status is HTTPStatus.OK and body["result"]["spawner"], body
            listed = len(listed_charts(await control.observations()))
            return status, body, listed

        expected = 3 + publishers
        await with_chart_service(
            HUB_URL,
            until(
                charts,
                lambda result: result[0] is HTTPStatus.OK
                and result[1]["result"]["chart_count"] == expected
                and result[2] == expected,
                CHART_SETUP_S,
                f"the owned terminal's {expected} listed charts",
                interval=1,
            ),
        )
        yield held, symbols[publishers:]
    finally:
        await unsubscribe(session, held)


@pytest.mark.category(Category.CHART_LOAD)
async def test_99_charts_and_ten_fresh_subscriptions_keep_the_spawner_alive(live, throwaway):
    session, _ = live
    async with loaded_charts(session, throwaway, 96) as (old, candidates):
        since = time.time()
        await unsubscribe(session, old[:15])
        fresh = candidates[:10]
        try:
            await asyncio.gather(
                *(session.subscribe(Subscription(Stream.TICKS, symbol)) for symbol in fresh)
            )
            deadline = time.monotonic() + STARVATION_S
            while time.monotonic() < deadline:
                status, body = await health(HUB_URL)
                assert status is HTTPStatus.OK and body["result"]["spawner"], body
                await asyncio.sleep(1)
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: throwaway.logs(since),
                    lambda log: all(
                        f"publisher EA for {symbol} connected:" in log for symbol in fresh
                    ),
                    SAFETY_TIMEOUT_S,
                    "all ten fresh publishers' hellos",
                ),
            )
            await with_chart_service(
                HUB_URL,
                asyncio.wait_for(
                    asyncio.gather(
                        *(
                            session.deferring(calls.Call.SYMBOL_INFO_TICK, symbol=symbol)
                            for symbol in fresh
                        )
                    ),
                    SAFETY_TIMEOUT_S,
                ),
            )
            status, body = await health(HUB_URL)
            assert status is HTTPStatus.OK and body["result"]["spawner"], body
            log = await throwaway.logs(since)
            assert "pong is overdue" not in log, log
        finally:
            await unsubscribe(session, fresh)


@pytest.mark.category(Category.CHART_CAPACITY)
async def test_capacity_is_reported_without_losing_the_spawner(live, throwaway):
    session, _ = live
    async with loaded_charts(session, throwaway, 96) as (old, candidates):
        last_slot, fresh = candidates[:2]
        since = time.time()
        try:
            await session.subscribe(Subscription(Stream.TICKS, last_slot))
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: chart_service(HUB_URL),
                    lambda body: body["result"]["chart_count"] == 99
                    and body["result"]["chart_limit_refused_at"] == 99,
                    CHART_SETUP_S,
                    "the terminal's refusal of the chart after 99",
                ),
            )
            status, body = await health(HUB_URL)
            assert status is HTTPStatus.OK and body["result"]["chart_limit"], body
            await session.subscribe(Subscription(Stream.TICKS, fresh))
            log = await with_chart_service(
                HUB_URL,
                until(
                    lambda: throwaway.logs(since),
                    lambda text: f"cannot open '{fresh}': ChartOpen failed: 4105" in text
                    and f"cannot open the publisher chart of {fresh}" in text,
                    SAFETY_TIMEOUT_S,
                    "the terminal's capacity refusal and the hub's warning",
                ),
            )
            assert "spawner" in log
            with pytest.raises(EaError) as refused:
                await session.request(calls.Call.SYMBOL_INFO_TICK, symbol=fresh)
            assert refused.value.last_error != 0
            answered = await session.submit(
                symbol=fresh,
                magic=0,
                comment="capacity",
                side=CommandSide.BUY,
                kind=CommandKind.LIMIT,
                volume=0.01,
                price=0.00001,
                trigger=0.0,
                expiry=int(time.time()) - DAY_S,
                deviation=0,
            )
            assert len(answered.result) == 1
            assert answered.result[0].result["retcode"] > 0
            # The refused last slot is withdrawn first, so the one freed slot meets one wanted
            # symbol.
            await unsubscribe(session, [last_slot])
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: throwaway.logs(since),
                    lambda text: f"the publisher chart of {last_slot}, asked for and never served, "
                    "out of use for" in text,
                    SAFETY_TIMEOUT_S,
                    "the refused last slot's open withdrawn",
                ),
            )
            released = old[-1]
            await unsubscribe(session, [released])
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: chart_service(HUB_URL),
                    lambda body: body["result"]["chart_count"] < 99,
                    SAFETY_TIMEOUT_S,
                    "a released chart's capacity",
                ),
            )
            freed_at = time.time()
            # The failure stands until the spawner's next answer: the idle sweep sends the
            # subscribed chart's open again, and its opening clears the failure.
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: throwaway.logs(freed_at),
                    lambda text: f"the spawner opened the publisher chart of {fresh}" in text
                    or f"publisher EA for {fresh} connected:" in text,
                    SAFETY_TIMEOUT_S,
                    "the failed publisher's open after capacity is released",
                ),
            )
            await with_chart_service(
                HUB_URL,
                asyncio.wait_for(
                    session.deferring(calls.Call.SYMBOL_INFO_TICK, symbol=fresh),
                    SAFETY_TIMEOUT_S,
                ),
            )
            status, body = await health(HUB_URL)
            assert status is HTTPStatus.OK and body["result"]["spawner"], body
            assert "pong is overdue" not in await throwaway.logs(since)
        finally:
            await unsubscribe(session, [last_slot, fresh])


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
    await throwaway.command(ProbeCommand.CREATE_TICKS, symbol)
    reading = None
    paused = False
    try:
        await subscribe(observed, [symbol])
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
