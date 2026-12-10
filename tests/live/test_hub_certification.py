"""Certification on demo hubs and explicitly selected throwaway servers; never a unit-tier run."""

import asyncio
import json
import os
import re
import time
from contextlib import asynccontextmanager
from http import HTTPStatus
from urllib.error import URLError

import pytest
from certification import (
    COLD_READ_SYMBOL,
    HISTORY_SYMBOLS,
    SAFETY_TIMEOUT_S,
    ProbeCommand,
    ProbeEvent,
    Throwaway,
    assert_history_symbol,
    assert_stray_closed,
    container_log_time,
    health,
    journal_after,
    journal_event_time,
    listed_charts,
    observed_pending,
    publisher_ready,
    retained_publisher_closes,
    selected_symbols,
    until,
    with_chart_service,
)
from test_hub_live import (
    DAY_S,
    HUB_URL,
    MAGIC,
    SYMBOL,
    Owner,
    Stamped,
    ask,
    assert_flat,
    connected,
    verdict_of,
)

from functional.categories import Category
from mt5connector.client.errors import NotSent, ResponseLost
from mt5connector.server.ws_server import _CLOSE_BOUND_S
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import ChartRole, CommandKind, CommandSide, Stream, Subscription

pytestmark = pytest.mark.skipif(SYMBOL is None, reason="MT5_LIVE_HUB_SYMBOL is not set")
Call = calls.Call


@pytest.fixture
async def live():
    owner = Stamped()
    session = await connected(owner)
    try:
        yield session, owner
    finally:
        await session.disconnect()


@pytest.fixture
async def throwaway():
    if not os.environ.get("MT5_CERT_CONTAINER"):
        pytest.skip("throwaway certification controls are not selected")
    control = Throwaway()
    await control.begin_scenario()
    try:
        yield control
    finally:
        await control.restore_network()


async def symbols_for(session, count, control=None):
    listing = (await ask(session, Call.SYMBOLS_GET)).result
    excluded = {SYMBOL, *HISTORY_SYMBOLS} | set(
        json.loads(os.environ.get("MT5_CERT_EXCLUDED_SYMBOLS", "[]"))
    )
    if control is not None:
        excluded.add(control.resync_symbol)
        rows = await control.observations()
        excluded |= set(selected_symbols(rows)) | set(listed_charts(rows).values())
        now = time.time()
        excluded |= retained_publisher_closes(
            await control.logs(now - _CLOSE_BOUND_S), now, _CLOSE_BOUND_S
        )
    symbols = [
        row.name
        for row in listing
        if row.name not in excluded and row.trade_mode == mirror.SYMBOL_TRADE_MODE_FULL
    ]
    assert symbols, "certification needs unused fully tradable symbols"
    if count is not None:
        assert len(symbols) >= count, f"certification needs {count} unused fully tradable symbols"
        return symbols[:count]
    return symbols


async def subscribe(session, symbols):
    await asyncio.gather(
        *(session.subscribe(Subscription(Stream.TICKS, symbol)) for symbol in symbols)
    )
    await asyncio.gather(*(publisher_ready(session, symbol) for symbol in symbols))


async def unsubscribe(session, symbols):
    await asyncio.gather(
        *(session.unsubscribe(Subscription(Stream.TICKS, symbol)) for symbol in symbols)
    )


def close_backlog(log, symbols, *, acknowledged_at=None):
    if acknowledged_at is None:
        lines = log.splitlines()
    else:
        lines = []
        for line in log.splitlines():
            event = journal_event_time(line)
            if event is None:
                event = container_log_time(line)
            if event < acknowledged_at:
                lines.append(line)
    requested = set()
    closed = set()
    for line in lines:
        asked = re.search(r"the (\w+) chart of (.+) out of use for \d+ s: closing it$", line)
        finished = re.search(r"ticks: closed the (\w+) chart of '(.*)'$", line)
        if asked is not None and asked[2] in symbols:
            requested.add((ChartRole(asked[1]), asked[2]))
        if finished is not None:
            closed.add((ChartRole(finished[1]), finished[2]))
    return requested, requested - closed


def close_indices(lines):
    return [
        index
        for index, line in enumerate(lines)
        if "ticks: closed the " in line or "ticks: closed chart " in line
    ]


async def no_hidden_removal(control, before):
    rows = await control.observations()
    assert not any(row.event is ProbeEvent.WATCH_GONE and not row.visible for row in rows[before:])


async def retire_publisher(control, symbol, since, last_used):
    # Retained close bookkeeping + idle grace + the next sweep.
    deadline = time.monotonic() + SAFETY_TIMEOUT_S
    while time.monotonic() < deadline:
        log = await control.logs(since)
        for line in log.splitlines():
            if (
                f"publisher EA for {symbol} connected:" in line
                or f"the spawner keeps the publisher chart of {symbol} open:" in line
            ):
                last_used = max(last_used, container_log_time(line))
        grace = last_used + control.idle_seconds - time.time()
        if grace > 0:
            await asyncio.sleep(grace)
        else:
            current = await control.command(ProbeCommand.FIND_PUBLISHER, symbol)
            if current.chart:
                await control.command(ProbeCommand.CLOSE_SYMBOL, symbol)
            await control.caught_up_log(since)
            if symbol not in listed_charts(await control.observations()).values():
                latest = await control.logs(since)
                touched = [
                    container_log_time(line)
                    for line in latest.splitlines()
                    if f"publisher EA for {symbol} connected:" in line
                    or f"the spawner keeps the publisher chart of {symbol} open:" in line
                ]
                if not touched or max(touched) + control.idle_seconds <= time.time():
                    return
            await asyncio.sleep(0.02)
    raise AssertionError("the held symbol's replacement publisher did not retire")


@pytest.mark.category(Category.SCHEDULING)
async def test_account_load_keeps_health_and_two_publishers_responsive(live, throwaway):
    observer, _ = live
    await subscribe(observer, [SYMBOL])
    candidates = await symbols_for(observer, 1, throwaway)
    fresh = None
    owners = [Owner() for _ in range(10)]
    sessions = await asyncio.gather(*(connected(owner) for owner in owners))
    now = int(time.time())
    started = asyncio.Event()
    finished = asyncio.Event()
    statuses = []

    async def account_reads(session):
        started.set()
        return await asyncio.gather(
            ask(session, Call.HISTORY_DEALS_GET, date_from=now - 30 * DAY_S, date_to=now),
            ask(session, Call.SYMBOLS_GET),
        )

    async def sample_health():
        while not finished.is_set():
            status, body = await health(HUB_URL)
            statuses.append(status)
            assert status is HTTPStatus.OK and body["result"]["account"] is True, body
            try:
                await asyncio.wait_for(finished.wait(), 1)
            except TimeoutError:
                pass

    sampling = asyncio.create_task(sample_health())
    reads = asyncio.gather(*(account_reads(session) for session in sessions))
    loaded = []
    reads.add_done_callback(lambda _: loaded.append(time.time()))
    try:
        await started.wait()
        await asyncio.wait_for(
            observer.request(Call.SYMBOL_INFO_TICK, symbol=SYMBOL), calls.READ_DEADLINE_S
        )
        fresh = candidates[0]
        since = time.time()
        await observer.subscribe(Subscription(Stream.TICKS, fresh))

        def fresh_publisher(line):
            return (
                line.endswith(f"the spawner opened the publisher chart of {fresh}")
                or f"publisher EA for {fresh} connected:" in line
            )

        log = await with_chart_service(
            HUB_URL,
            until(
                lambda: throwaway.logs(since),
                lambda log: any(fresh_publisher(line) for line in log.splitlines()),
                SAFETY_TIMEOUT_S,
                "the fresh publisher's chart-open acknowledgement or hello",
            ),
        )
        seen = min(container_log_time(line) for line in log.splitlines() if fresh_publisher(line))
        answers = await reads
        assert len(answers) == 10 and all(len(pair) == 2 for pair in answers)
        assert seen < loaded[0], "the fresh publisher was seen only after the account load ended"
    finally:
        finished.set()
        await sampling
        if not reads.done():
            reads.cancel()
        await asyncio.gather(reads, return_exceptions=True)
        if fresh is not None:
            await observer.unsubscribe(Subscription(Stream.TICKS, fresh))
        await asyncio.gather(*(session.disconnect() for session in sessions))
    assert statuses and all(status is HTTPStatus.OK for status in statuses)


@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_symbol_account_calls_have_publisher_pending_labels(live):
    session, _ = live
    await ask(session, Call.SYMBOL_INFO_TICK, symbol=SYMBOL)
    answers, roles = await observed_pending(
        HUB_URL,
        [
            session.request(call, symbol=SYMBOL)
            for _ in range(16)
            for call in (Call.POSITIONS_GET, Call.SYMBOL_MARGIN_RATE)
        ],
    )
    assert len(answers) == 32
    assert ChartRole.PUBLISHER in roles
    assert ChartRole.SPAWNER not in roles and ChartRole.ACCOUNT not in roles


@pytest.mark.category(Category.EXECUTION)
async def test_execution_serves_a_command_without_a_publisher(live, throwaway):
    session, _ = live
    candidates = await symbols_for(session, 1, throwaway)
    for symbol in candidates:
        request = {
            "symbol": symbol,
            "magic": MAGIC,
            "comment": "refused",
            "side": CommandSide.BUY,
            "kind": CommandKind.LIMIT,
            "volume": 0.01,
            "price": 0.00001,
            "trigger": 0.0,
            "expiry": int(time.time()) - DAY_S,
            "deviation": 0,
        }
        assert symbol not in listed_charts(await throwaway.observations()).values()
        answered = await asyncio.wait_for(session.submit(**request), SAFETY_TIMEOUT_S)
        assert len(answered.result) == 1
        assert answered.result[0].result["retcode"] > 0
        await assert_flat(session)


@pytest.mark.parametrize("stray", [False, True], ids=["fresh", "same-symbol-stray"])
@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_fifteen_closes_do_not_delay_a_fresh_open(live, throwaway, stray):
    session, _ = live
    symbols = await symbols_for(session, 16, throwaway)
    old, fresh = symbols[:15], symbols[15]
    await subscribe(session, old)
    before = len(await throwaway.observations())
    since = time.time()
    try:
        try:
            if stray:
                stray_chart = await throwaway.command(
                    ProbeCommand.OPEN_STRAY, fresh, pause_terminal=True
                )
                assert stray_chart.chart in listed_charts(await throwaway.observations())
            else:
                # The spawner serves fifteen closes faster than the fresh subscription reaches it.
                await throwaway.command(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
            await unsubscribe(session, old)
            await until(
                lambda: throwaway.logs(since),
                lambda log: len(close_backlog(log, old)[0]) == 15,
                SAFETY_TIMEOUT_S,
                "the hub's fifteen idle-close requests",
            )
            at_request = await throwaway.logs(since)
            assert close_backlog(at_request, old)[1], "the fixture's close backlog already drained"
            if stray:
                assert f"closed chart {stray_chart.chart} of '{fresh}'" not in at_request
            await session.subscribe(Subscription(Stream.TICKS, fresh))
            acknowledged_at = int(time.time() * 1000) / 1000
        finally:
            await throwaway.resume_terminal()
        await with_chart_service(
            HUB_URL,
            until(
                lambda: throwaway.logs(since),
                lambda log: f"publisher EA for {fresh} connected:" in log,
                SAFETY_TIMEOUT_S,
                "the fresh publisher's hello",
            ),
        )
        # The terminal writes its experts log tens of seconds late; the probe's samples are current.
        await with_chart_service(
            HUB_URL,
            until(
                throwaway.observations,
                lambda rows: {
                    row.symbol
                    for row in rows[before:]
                    if row.event is ProbeEvent.CHART_GONE and row.symbol in old
                }
                == set(old),
                SAFETY_TIMEOUT_S,
                "all fifteen publisher closes",
            ),
        )
        log = await throwaway.caught_up_log(since)
        lines = journal_after(log, acknowledged_at)
        opened = next(
            index
            for index, line in enumerate(lines)
            if f"opened the publisher chart of '{fresh}'" in line
        )
        queued_closes = [
            index
            for index, line in enumerate(lines)
            if any(f"closed the publisher chart of '{symbol}'" in line for symbol in old)
        ]
        assert len([index for index in queued_closes if index < opened]) <= 1
        assert any(index > opened for index in queued_closes), "the close backlog already drained"
        if stray:
            observations = await with_chart_service(
                HUB_URL,
                until(
                    throwaway.observations,
                    lambda rows: any(
                        row.event is ProbeEvent.CHART_GONE and row.chart == stray_chart.chart
                        for row in rows
                    )
                    and stray_chart.chart not in listed_charts(rows),
                    SAFETY_TIMEOUT_S,
                    "the stray's disappearance",
                ),
            )
            log = await throwaway.caught_up_log(since)
            observations = (await throwaway.observations())[before:]
            created = next(
                row
                for row in observations
                if row.event is ProbeEvent.CHART_ADDED and row.chart == stray_chart.chart
            )
            assert_stray_closed(log, observations, created)
        await no_hidden_removal(throwaway, before)
    finally:
        await unsubscribe(session, [*old, fresh])


@asynccontextmanager
async def resync_then_fresh_publisher(session, throwaway):
    """Checks that a fresh publisher opens and says hello after the body's first history read."""
    assert_history_symbol(throwaway.resync_symbol)
    fresh = (await symbols_for(session, 1, throwaway))[0]
    since = time.time()
    try:
        unused = await throwaway.run(
            "exec",
            throwaway.container,
            "python3",
            "-c",
            "import json,os,sys; "
            "from mt5connector.server.settings import read_hub_settings; "
            "root=read_hub_settings(os.environ).history_store; "
            "record=root/'.mt5-connector/resync.json'; "
            "print(json.dumps({'files':list(map(str,root.glob('*/ticks/'+sys.argv[1]+'/*.tkc'))),"
            "'recorded':record.exists() and sys.argv[1] in json.loads(record.read_text())}))",
            throwaway.resync_symbol,
        )
        prepared = json.loads(unused)
        assert (
            not prepared["files"] and not prepared["recorded"]
        ), "the re-sync setup requires a symbol with no tick store or first-download record"
        yield
        async with asyncio.timeout(SAFETY_TIMEOUT_S):
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: throwaway.logs(since),
                    lambda text: f"re-sync of {throwaway.resync_symbol}:" in text
                    and f"chart close pending: {ChartRole.HISTORY} {throwaway.resync_symbol}"
                    in text,
                    SAFETY_TIMEOUT_S,
                    "the re-sync's history close",
                ),
            )
            await session.subscribe(Subscription(Stream.TICKS, fresh))
            await with_chart_service(
                HUB_URL,
                until(
                    lambda: throwaway.logs(since),
                    lambda text: f"the spawner opened the publisher chart of {fresh}" in text
                    and f"publisher EA for {fresh} connected:" in text,
                    SAFETY_TIMEOUT_S,
                    "the unrelated publisher's chart-open acknowledgement and hello",
                ),
            )
            snapshot = await throwaway.history_snapshot(throwaway.resync_symbol)
            print(json.dumps({"after_first_download": snapshot}, sort_keys=True))
    finally:
        await unsubscribe(session, [fresh])


async def fresh_publisher_after_history_read(live, throwaway):
    session, _ = live
    async with resync_then_fresh_publisher(session, throwaway):
        ranges = await with_chart_service(
            HUB_URL,
            session.deferring(
                Call.RANGES, symbol=throwaway.resync_symbol, source=calls.Source.TERMINAL
            ),
        )
        assert ranges.result.first_tick > 0, "the prepared history needs real ticks"


@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_market_watch_drops_a_symbol_only_after_its_chart_is_gone(live, throwaway):
    session, _ = live
    symbol = (await symbols_for(session, 1, throwaway))[0]
    await subscribe(session, [symbol])
    await market_watch_removal(session, throwaway, symbol)


async def market_watch_removal(session, throwaway, symbol):
    since = time.time()
    before = len(await throwaway.observations())
    await unsubscribe(session, [symbol])
    rows = await with_chart_service(
        HUB_URL,
        until(
            throwaway.observations,
            lambda rows: any(
                row.event is ProbeEvent.WATCH_GONE and row.symbol == symbol for row in rows[before:]
            ),
            SAFETY_TIMEOUT_S,
            "the unused symbol's Market Watch removal",
        ),
    )
    removed = next(
        index
        for index in range(before, len(rows))
        if rows[index].event is ProbeEvent.WATCH_GONE and rows[index].symbol == symbol
    )
    assert any(
        row.event is ProbeEvent.CHART_GONE and row.symbol == symbol for row in rows[before:removed]
    ), rows[before : removed + 1]
    assert symbol not in listed_charts(rows[:removed]).values(), rows[before : removed + 1]
    log = await throwaway.caught_up_log(since)
    assert f"took '{symbol}' out of Market Watch" in log
    await no_hidden_removal(throwaway, before)


@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_hidden_conversion_symbols_stay_selected_through_a_cursor_round(live, throwaway):
    session, _ = live
    before = await throwaway.observations()
    hidden = {symbol for symbol, row in selected_symbols(before).items() if not row.visible}
    assert hidden, "certification needs the terminal's hidden conversion symbols"
    await ask(session, Call.SYMBOLS_GET)
    after = await until(
        throwaway.observations,
        lambda rows: any(row.event is ProbeEvent.CHART_SAMPLE for row in rows[len(before) :]),
        SAFETY_TIMEOUT_S,
        "the next complete native chart listing",
    )
    assert {symbol for symbol, row in selected_symbols(after).items() if not row.visible} == hidden
    await no_hidden_removal(throwaway, len(before))


@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_a_held_symbol_is_reported_once_and_kept(live, throwaway):
    session, owner = live
    account = (await ask(session, Call.ACCOUNT_INFO)).result
    if not account.trade_allowed:
        pytest.skip("the held-position certification case requires the demo half")
    for candidate in await symbols_for(session, None, throwaway):
        if await throwaway.trade_session_open(candidate):
            symbol = candidate
            break
    else:
        pytest.fail("no unused fully tradable symbol has an open terminal trade session")
    await subscribe(session, [symbol])
    info = (await ask(session, Call.SYMBOL_INFO, symbol=symbol)).result
    await session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    order = {
        "symbol": symbol,
        "magic": MAGIC,
        "comment": "held",
        "side": CommandSide.BUY,
        "kind": CommandKind.MARKET,
        "volume": info.volume_min,
        "price": 0.0,
        "trigger": 0.0,
        "expiry": 0,
        "deviation": 50,
    }
    since = time.time()
    try:
        current = await throwaway.command(ProbeCommand.FIND_PUBLISHER, symbol)
        assert current.chart > 0, "the prepared publisher is not listed"
        await unsubscribe(session, [symbol])
        await with_chart_service(
            HUB_URL,
            until(
                throwaway.observations,
                lambda rows: any(
                    row.event is ProbeEvent.CHART_GONE
                    and row.chart == current.chart
                    and row.microseconds >= current.microseconds
                    for row in rows
                ),
                SAFETY_TIMEOUT_S,
                "the current publisher's idle close",
            ),
        )
        absent = await throwaway.command(ProbeCommand.FIND_PUBLISHER, symbol)
        assert absent.chart == 0, "a replacement publisher is already serving"
        sent_at = time.time()
        sent = await session.submit(**order)
        verdict = await owner.first(
            verdict_of(sent.result[0].result["request_id"]), SAFETY_TIMEOUT_S
        )
        assert verdict.result["retcode"] in (
            mirror.TRADE_RETCODE_DONE,
            mirror.TRADE_RETCODE_DONE_PARTIAL,
        )
        deals = (await ask(session, Call.HISTORY_DEALS_GET, ticket=verdict.result["deal"])).result
        assert len(deals) == 1
        filled_at = deals[0].time_msc / 1000
        await throwaway.command(ProbeCommand.CLOSE_SYMBOL, symbol)
        await with_chart_service(HUB_URL, retire_publisher(throwaway, symbol, since, sent_at))
        await with_chart_service(
            HUB_URL,
            until(
                lambda: throwaway.logs(since),
                lambda log: f"'{symbol}' stays in Market Watch:" in log,
                SAFETY_TIMEOUT_S,
                "the held-symbol report",
            ),
        )
        log = "\n".join(journal_after(await throwaway.caught_up_log(since), filled_at))
        assert log.count(f"'{symbol}' stays in Market Watch:") == 1
        assert f"took '{symbol}' out of Market Watch" not in log
        assert symbol in selected_symbols(await throwaway.observations())
    finally:
        positions = (await ask(session, Call.POSITIONS_GET, symbol=symbol)).result
        for position in positions:
            if position.magic == MAGIC:
                closed = await session.close(
                    symbol=symbol,
                    magic=MAGIC,
                    comment="held-close",
                    position=position.identifier,
                    side=CommandSide.SELL,
                    volume=position.volume,
                    deviation=50,
                )
                await owner.first(
                    verdict_of(closed.result[0].result["request_id"]), SAFETY_TIMEOUT_S
                )

        async def remaining():
            return [
                position
                for position in (await ask(session, Call.POSITIONS_GET, symbol=symbol)).result
                if position.magic == MAGIC
            ]

        await until(
            remaining,
            lambda rows: not rows,
            SAFETY_TIMEOUT_S,
            "the certification position's close",
        )


@pytest.mark.category(Category.TERMINAL_DISRUPTIONS)
async def test_reconnect_readd_is_removed_after_its_readd_never_while_its_chart_is_listed(
    live, throwaway
):
    before = len(await throwaway.observations())
    since = time.time()
    await throwaway.cut_network()
    try:
        await until(
            throwaway.observations,
            lambda rows: any(row.event is ProbeEvent.DISCONNECTED for row in rows[before:]),
            SAFETY_TIMEOUT_S,
            "the terminal's observed disconnection",
        )
    finally:
        await throwaway.restore_network()
    await until(
        lambda: throwaway.logs(since),
        lambda log: re.search(r"\bterminal synchronized with\b", log) is not None,
        SAFETY_TIMEOUT_S,
        "the terminal's broker synchronization",
    )
    disconnected = [
        row
        for row in (await throwaway.observations())[before:]
        if row.event is ProbeEvent.DISCONNECTED
    ]
    rows = await until(
        throwaway.observations,
        lambda rows: any(
            row.event is ProbeEvent.WATCH_SELECTED
            and row.visible
            and row.microseconds >= disconnected[-1].microseconds
            for row in rows[before:]
        ),
        SAFETY_TIMEOUT_S,
        "the terminal's actual visible re-adds",
    )
    readded = [
        index
        for index in range(before, len(rows))
        if rows[index].event is ProbeEvent.WATCH_SELECTED
        and rows[index].visible
        and rows[index].microseconds >= disconnected[-1].microseconds
    ]
    assert readded
    print(json.dumps({"readded": sorted({rows[index].symbol for index in readded})}))
    for selected in readded:
        symbol = rows[selected].symbol

        def removal(rows, selected=selected, symbol=symbol):
            return next(
                (
                    index
                    for index in range(selected + 1, len(rows))
                    if rows[index].event is ProbeEvent.WATCH_GONE and rows[index].symbol == symbol
                ),
                None,
            )

        rows = await until(
            throwaway.observations,
            lambda rows, removal=removal: removal(rows) is not None,
            SAFETY_TIMEOUT_S,
            "the visibly re-added symbol's removal",
        )
        gone = removal(rows)
        assert symbol not in listed_charts(rows[:gone]).values(), rows[selected : gone + 1]
    await no_hidden_removal(throwaway, before)


@pytest.mark.category(Category.CHART_CEILING)
async def test_read_only_ceiling_86_publishers_15_idle_and_10_fresh(live, throwaway):
    session, _ = live
    if os.environ.get("MT5_CERT_CEILING") != "1":
        pytest.skip("the once-per-certification ceiling run is not selected")
    account = (await ask(session, Call.ACCOUNT_INFO)).result
    assert account.trade_mode == mirror.ACCOUNT_TRADE_MODE_DEMO, "the ceiling needs the demo login"
    names = await symbols_for(session, 96, throwaway)
    old, fresh = names[:86], names[86:]
    idle, retained = old[:15], old[15:]
    case_deadline = time.monotonic() + 1200
    since = time.time()
    try:
        await asyncio.wait_for(subscribe(session, old), max(0, case_deadline - time.monotonic()))
        await with_chart_service(
            HUB_URL,
            until(
                throwaway.observations,
                lambda rows: set(old) <= set(listed_charts(rows).values()),
                max(0, case_deadline - time.monotonic()),
                "86 publisher charts",
            ),
        )

        async def subscribe_fresh(symbol):
            await session.subscribe(Subscription(Stream.TICKS, symbol))
            return int(time.time() * 1000) / 1000

        try:
            await throwaway.command(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
            await unsubscribe(session, idle)
            queued = await until(
                lambda: throwaway.logs(since),
                lambda log: len(close_backlog(log, idle)[0]) >= 15,
                SAFETY_TIMEOUT_S,
                "the ceiling run's idle-close requests",
            )
            waiting = close_backlog(queued, idle)[1]
            assert waiting, "the fixture's close backlog already drained"
            acknowledged_at = min(
                await asyncio.gather(*(subscribe_fresh(symbol) for symbol in fresh))
            )
        finally:
            await throwaway.resume_terminal()
        await asyncio.wait_for(
            asyncio.gather(*(publisher_ready(session, symbol) for symbol in fresh)),
            max(0, case_deadline - time.monotonic()),
        )
        log = await with_chart_service(
            HUB_URL,
            until(
                lambda: throwaway.logs(since),
                lambda log: all(
                    f"opened the publisher chart of '{symbol}'" in log for symbol in fresh
                ),
                SAFETY_TIMEOUT_S,
                "the ceiling run's ten publisher opens",
            ),
        )
        log = await throwaway.caught_up_log(since)
        lines = journal_after(log, acknowledged_at)
        first_opened = next(
            index
            for index, line in enumerate(lines)
            if any(f"opened the publisher chart of '{symbol}'" in line for symbol in fresh)
        )
        assert any(
            index > first_opened
            and any(
                f"closed the {role.value} chart of '{symbol}'" in line for role, symbol in waiting
            )
            for index, line in enumerate(lines)
        ), "the ceiling backlog drained before the first fresh open"
        for symbol in fresh:
            opened = next(
                index
                for index, line in enumerate(lines)
                if f"opened the publisher chart of '{symbol}'" in line
            )
            closed_before_open = [index for index in close_indices(lines) if index < opened]
            assert len(closed_before_open) <= len(waiting), symbol
            assert f"cannot open the publisher chart of '{symbol}'" not in log
        assert len(retained) == 71
    finally:
        await unsubscribe(session, [*old, *fresh])


async def restart_loses_an_inflight_read_refuses_outage_and_replays_subscriptions(
    live, throwaway, tmp_path
):
    session, owner = live
    try:
        await session.subscribe(Subscription(Stream.TICKS, SYMBOL))
        await publisher_ready(session, SYMBOL)
        await ask(session, Call.RANGES, symbol=COLD_READ_SYMBOL, source=calls.Source.TERMINAL)
    except BaseException:
        print(
            f"restart preparation failed for {SYMBOL!r} and {COLD_READ_SYMBOL!r}"
            f" at monotonic {time.monotonic()}"
        )
        print(await throwaway.run("logs", "--timestamps", throwaway.container, combine_output=True))
        print(await throwaway.observations())
        raise
    read = None
    killed = False
    try:
        # A stopped history EA cannot answer the read before the kill takes effect.
        await throwaway.command(ProbeCommand.LOG_BOUNDARY, "", pause_terminal=True)
        now = int(time.time())
        read = asyncio.create_task(
            session.request(
                Call.COPY_TICKS_RANGE,
                symbol=COLD_READ_SYMBOL,
                date_from=now - 30 * DAY_S,
                date_to=now,
                flags=mirror.COPY_TICKS_INFO,
                source=calls.Source.TERMINAL,
            )
        )
        await until(
            lambda: health(HUB_URL),
            lambda result: any(
                ChartRole[row["role"].upper()] is ChartRole.HISTORY
                and row["symbol"] == COLD_READ_SYMBOL
                for row in result[1]["result"]["pending"]
            ),
            SAFETY_TIMEOUT_S,
            "the history read in flight",
        )
        (tmp_path / "probe-before-restart.tsv").write_text(
            await throwaway.run(
                "exec",
                throwaway.container,
                "python3",
                "-c",
                "import pathlib,sys; print(pathlib.Path(sys.argv[1]).read_text(),end='')",
                throwaway.probe_file,
            )
        )
        await throwaway.run("kill", "--signal", "KILL", throwaway.container)
        killed = True
        with pytest.raises(ResponseLost):
            await asyncio.wait_for(read, SAFETY_TIMEOUT_S)
        with pytest.raises(NotSent):
            await asyncio.wait_for(session.request(Call.ACCOUNT_INFO), SAFETY_TIMEOUT_S)
    finally:
        if not killed:
            await throwaway.resume_terminal()
        await throwaway.start()
        if read is not None and not read.done():
            read.cancel()
            await asyncio.gather(read, return_exceptions=True)

    async def restarted_health():
        try:
            return await health(HUB_URL)
        except (URLError, ConnectionResetError, ConnectionRefusedError):
            return None, None

    await until(
        restarted_health,
        lambda result: result[0] is HTTPStatus.OK,
        SAFETY_TIMEOUT_S,
        "the restarted hub's verified clock",
        interval=1,
    )
    owner.frames.clear()
    owner.handed.clear()
    await owner.first(
        lambda frame: isinstance(frame, binary.Ticks) and frame.symbol == SYMBOL, SAFETY_TIMEOUT_S
    )
    answer = await asyncio.wait_for(session.deferring(Call.ACCOUNT_INFO), SAFETY_TIMEOUT_S)
    assert answer.result.currency
