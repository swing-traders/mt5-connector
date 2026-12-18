"""Publisher admission while the native spawner has history opens queued."""

import time

import pytest
from certification import HISTORY_SYMBOLS, SAFETY_TIMEOUT_S, ProbeCommand, until, with_chart_service
from test_hub_certification import symbols_for, unsubscribe
from test_spawner_live import scenario as scenario

from functional.categories import Category
from mt5connector.client.errors import NoPublisher
from mt5connector.wire import calls
from mt5connector.wire.push_wire import Stream, Subscription

pytestmark = pytest.mark.category(Category.COLD_HISTORY, order=2)


async def test_publisher_open_precedes_queued_history_opens(scenario):
    session, _, control, url = scenario
    history = HISTORY_SYMBOLS
    publisher = (await symbols_for(session, 1, control))[0]
    since = time.time()
    try:
        try:
            boundary = await control.command(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
            for symbol in history:
                with pytest.raises(NoPublisher):
                    await session.request(calls.Call.RANGES, symbol=symbol)
            queued = await control.logs(since)
            assert all(f"chart open sent: history {symbol}" in queued for symbol in history)
            await session.subscribe(Subscription(Stream.TICKS, publisher))
            await until(
                lambda: control.logs(since),
                lambda text: f"chart open sent: publisher {publisher}" in text,
                SAFETY_TIMEOUT_S,
                "the publisher open queued behind the history opens",
            )
        finally:
            await control.resume_terminal()

        async def chart_log():
            text = await control.logs(since)
            return text.partition(f"chart probe: log boundary {boundary.token}")[2]

        log = await with_chart_service(
            url,
            until(
                chart_log,
                lambda text: f"opened the publisher chart of '{publisher}'" in text
                and all(f"opened the history chart of '{symbol}'" in text for symbol in history),
                SAFETY_TIMEOUT_S,
                "the queued native chart opens",
            ),
        )
        lines = log.splitlines()
        opened = next(
            index
            for index, line in enumerate(lines)
            if f"opened the publisher chart of '{publisher}'" in line
        )
        histories = [
            next(
                index
                for index, line in enumerate(lines)
                if f"opened the history chart of '{symbol}'" in line
            )
            for symbol in history
        ]
        assert histories == sorted(histories), log
        assert opened < min(histories), log
    finally:
        await unsubscribe(session, [publisher])
