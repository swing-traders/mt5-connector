"""Certification on demo hubs and explicitly selected throwaway servers; never a unit-tier run."""

import asyncio
import json
import os
import re
import signal
import time
from contextlib import asynccontextmanager
from http import HTTPStatus
from urllib.error import URLError

import pytest
from certification import (
    COLD_READ_SYMBOL,
    HISTORY_SYMBOLS,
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
    pending_chart_close,
    probe_epoch,
    publisher_ready,
    retained_publisher_closes,
    selected_symbols,
    until,
)
from test_hub_live import (
    ANSWERED_S,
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

from mt5connector.client.errors import NotSent, NotServed, ResponseLost
from mt5connector.client.execution import SymbolFilling
from mt5connector.server.ws_server import _CLOSE_BOUND_S, _IDLE_SWEEP_S
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import ChartRole, Stream, Subscription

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
    await control.observations()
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
    deadline = time.monotonic() + _CLOSE_BOUND_S + control.idle_seconds + _IDLE_SWEEP_S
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
    try:
        await started.wait()
        await asyncio.wait_for(
            observer.request(Call.SYMBOL_INFO_TICK, symbol=SYMBOL), calls.READ_DEADLINE_S
        )
        fresh = candidates[0]
        since = time.time()
        beginning = time.monotonic()
        await observer.subscribe(Subscription(Stream.TICKS, fresh))
        await until(
            lambda: throwaway.logs(since),
            lambda log: any(
                line.endswith(f"the spawner opened the publisher chart of {fresh}")
                or f"publisher EA for {fresh} connected:" in line
                for line in log.splitlines()
            ),
            5,
            "the fresh publisher's chart-open acknowledgement or hello",
        )
        assert time.monotonic() - beginning <= 5
        answers = await reads
        assert len(answers) == 10 and all(len(pair) == 2 for pair in answers)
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


async def test_a_closed_publishers_command_is_refused_in_one_round_trip(live):
    session, _ = live
    candidates = await symbols_for(session, 5)
    for symbol in candidates:
        request = {
            "action": mirror.TRADE_ACTION_PENDING,
            "symbol": symbol,
            "volume": 0.01,
            "type": mirror.ORDER_TYPE_BUY_LIMIT,
            "price": 0.00001,
            "type_time": mirror.ORDER_TIME_SPECIFIED,
            "expiration": int(time.time()) - DAY_S,
            "type_filling": mirror.ORDER_FILLING_RETURN,
            "magic": MAGIC,
        }
        started = time.monotonic()
        try:
            await session.order_send(request)
        except NotServed:
            assert time.monotonic() - started < calls.READ_DEADLINE_S
            await session.subscribe(Subscription(Stream.TICKS, symbol))
            try:
                await publisher_ready(session, symbol)
                answered = await session.order_send(request)
                assert answered.result.retcode > 0
                await assert_flat(session)
            finally:
                await unsubscribe(session, [symbol])
            return
    pytest.fail("no candidate had a closed publisher")


@pytest.mark.parametrize("stray", [False, True], ids=["fresh", "same-symbol-stray"])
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
                throwaway.idle_seconds + _IDLE_SWEEP_S,
                "the hub's fifteen idle-close requests",
            )
            at_request = await throwaway.logs(since)
            assert close_backlog(at_request, old)[1], "the fixture's close backlog already drained"
            if stray:
                assert f"closed chart {stray_chart.chart} of '{fresh}'" not in at_request
            await session.subscribe(Subscription(Stream.TICKS, fresh))
            acknowledged = time.monotonic()
            acknowledged_at = int(time.time() * 1000) / 1000
        finally:
            await throwaway.resume_terminal()
        await until(
            lambda: throwaway.logs(since),
            lambda log: f"publisher EA for {fresh} connected:" in log,
            60,
            "the fresh publisher's hello",
        )
        assert time.monotonic() - acknowledged <= 60
        # The terminal writes its experts log tens of seconds late; the probe's samples are current.
        await until(
            throwaway.observations,
            lambda rows: {
                row.symbol
                for row in rows[before:]
                if row.event is ProbeEvent.CHART_GONE and row.symbol in old
            }
            == set(old),
            throwaway.idle_seconds + 15,
            "all fifteen publisher closes",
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
            observations = await until(
                throwaway.observations,
                lambda rows: any(
                    row.event is ProbeEvent.CHART_GONE and row.chart == stray_chart.chart
                    for row in rows
                )
                and stray_chart.chart not in listed_charts(rows),
                120,
                "the stray's disappearance",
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
async def resync_teardown_overlap(session, throwaway):
    """Asserts that an unrelated publisher opens while the re-sync symbol's history close, after
    the first download the body reads, is still pending."""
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
        terminal = await throwaway.terminal_host_pid()
        async with throwaway.follow_logs(since) as stream:

            async def follow_until(ending, description):
                while True:
                    raw = await stream.readline()
                    assert raw, f"hub log follower ended before {description}"
                    if raw.decode().rstrip().endswith(ending):
                        return

            async def open_while_pending():
                await follow_until(
                    f"chart close pending: {ChartRole.HISTORY} {throwaway.resync_symbol}",
                    "the re-sync close",
                )
                began = time.monotonic()
                await session.subscribe(Subscription(Stream.TICKS, fresh))
                await follow_until(
                    f"chart open sent: {ChartRole.PUBLISHER} {fresh}",
                    "the unrelated publisher's open",
                )
                os.kill(terminal, signal.SIGCONT)
                log = await until(
                    lambda: throwaway.logs(since),
                    lambda text: f"the spawner opened the publisher chart of {fresh}" in text,
                    max(0, 60 - (time.monotonic() - began)),
                    "the unrelated publisher's chart-open acknowledgement",
                )
                assert time.monotonic() - began <= 60
                lines = log.splitlines()
                opened = next(
                    index
                    for index, line in enumerate(lines)
                    if line.endswith(f"chart open sent: {ChartRole.PUBLISHER} {fresh}")
                )
                before_open = "\n".join(lines[:opened])
                assert f"re-sync of {throwaway.resync_symbol}:" in before_open
                assert pending_chart_close(
                    before_open, ChartRole.HISTORY, throwaway.resync_symbol
                ), "the re-sync close was answered before the unrelated open"

            opening = asyncio.create_task(open_while_pending())
            try:
                yield
                # The terminal answers the close faster than the follower and a subscription reach
                # the hub; stopped before the next sweep sends it, it holds the close pending.
                os.kill(terminal, signal.SIGSTOP)
                await asyncio.wait_for(opening, ANSWERED_S)
                snapshot = await throwaway.history_snapshot(throwaway.resync_symbol)
                print(json.dumps({"after_first_download": snapshot}, sort_keys=True))
            finally:
                os.kill(terminal, signal.SIGCONT)
                if not opening.done():
                    opening.cancel()
                await asyncio.gather(opening, return_exceptions=True)
    finally:
        await unsubscribe(session, [fresh])


async def test_a_resyncs_own_teardown_does_not_hold_another_symbols_open(live, throwaway):
    session, _ = live
    async with resync_teardown_overlap(session, throwaway):
        ranges = await session.deferring(
            Call.RANGES, symbol=throwaway.resync_symbol, source=calls.Source.TERMINAL
        )
        assert ranges.result.first_tick > 0, "the prepared history needs real ticks"


async def test_market_watch_after_chart_gone_within_232ms_plus_slow_pass_time(live, throwaway):
    session, _ = live
    symbol = (await symbols_for(session, 1, throwaway))[0]
    await subscribe(session, [symbol])
    await market_watch_removal(session, throwaway, symbol)


async def market_watch_removal(session, throwaway, symbol):
    since = time.time()
    before = len(await throwaway.observations())
    await unsubscribe(session, [symbol])
    rows = await until(
        throwaway.observations,
        lambda rows: any(
            row.event is ProbeEvent.WATCH_GONE and row.symbol == symbol for row in rows[before:]
        ),
        throwaway.idle_seconds + 10,
        "the unused symbol's Market Watch removal",
    )
    gone = next(
        row for row in rows[before:] if row.event is ProbeEvent.CHART_GONE and row.symbol == symbol
    )
    removed = next(
        row for row in rows[before:] if row.event is ProbeEvent.WATCH_GONE and row.symbol == symbol
    )
    log = await throwaway.caught_up_log(since)
    rows = await throwaway.observations()
    epoch = probe_epoch(log, rows)
    start = epoch + gone.microseconds / 1_000_000
    end = epoch + removed.microseconds / 1_000_000
    slow_ms = sum(
        int(match[1])
        for line in log.splitlines()
        if (match := re.search(r"slow tick: (\d+) ms .*role=spawner", line)) is not None
        and start <= journal_event_time(line) <= end
    )
    assert 0 <= removed.microseconds - gone.microseconds <= 232_000 + slow_ms * 1000, (
        gone,
        removed,
        log,
    )
    assert f"took '{symbol}' out of Market Watch" in log
    await no_hidden_removal(throwaway, before)


async def test_hidden_conversion_symbols_stay_selected_through_a_cursor_round(live, throwaway):
    session, _ = live
    before = await throwaway.observations()
    hidden = {symbol for symbol, row in selected_symbols(before).items() if not row.visible}
    assert hidden, "certification needs the terminal's hidden conversion symbols"
    await ask(session, Call.SYMBOLS_GET)
    await asyncio.sleep(3)
    after = await throwaway.observations()
    assert {symbol for symbol, row in selected_symbols(after).items() if not row.visible} == hidden
    await no_hidden_removal(throwaway, len(before))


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
    tick = (await ask(session, Call.SYMBOL_INFO_TICK, symbol=symbol)).result
    await session.subscribe(Subscription(Stream.TRADE_TRANSACTIONS))
    filling = (
        mirror.ORDER_FILLING_FOK
        if SymbolFilling(info.filling_mode) & SymbolFilling.FOK
        else mirror.ORDER_FILLING_IOC
    )
    order = {
        "action": mirror.TRADE_ACTION_DEAL,
        "symbol": symbol,
        "type": mirror.ORDER_TYPE_BUY,
        "volume": info.volume_min,
        "price": tick.ask,
        "type_filling": filling,
        "magic": MAGIC,
    }
    since = time.time()
    try:
        current = await throwaway.command(ProbeCommand.FIND_PUBLISHER, symbol)
        assert current.chart > 0, "the prepared publisher is not listed"
        await unsubscribe(session, [symbol])
        # Retained close bookkeeping + the current idle period + the next idle sweep.
        idle_close_s = _CLOSE_BOUND_S + throwaway.idle_seconds + _IDLE_SWEEP_S
        await until(
            throwaway.observations,
            lambda rows: any(
                row.event is ProbeEvent.CHART_GONE
                and row.chart == current.chart
                and row.microseconds >= current.microseconds
                for row in rows
            ),
            idle_close_s,
            "the current publisher's idle close",
        )
        absent = await throwaway.command(ProbeCommand.FIND_PUBLISHER, symbol)
        assert absent.chart == 0, "a replacement publisher is already serving"
        request_id = session._next_request_id
        began = time.monotonic()
        with pytest.raises(NotServed):
            unexpected = await session.order_send(order)
            await owner.first(verdict_of(unexpected.result.request_id), 30)
        assert session._next_request_id == request_id + 1
        assert time.monotonic() - began < calls.READ_DEADLINE_S
        await session.subscribe(Subscription(Stream.TICKS, symbol))
        try:
            await publisher_ready(session, symbol)
        finally:
            await unsubscribe(session, [symbol])
        sent_at = time.time()
        sent = await session.order_send(order)
        verdict = await owner.first(verdict_of(sent.result.request_id), 30)
        assert verdict.result["retcode"] in (
            mirror.TRADE_RETCODE_DONE,
            mirror.TRADE_RETCODE_DONE_PARTIAL,
        )
        deals = (await ask(session, Call.HISTORY_DEALS_GET, ticket=verdict.result["deal"])).result
        assert len(deals) == 1
        filled_at = deals[0].time_msc / 1000
        await throwaway.command(ProbeCommand.CLOSE_SYMBOL, symbol)
        await retire_publisher(throwaway, symbol, since, sent_at)
        await until(
            lambda: throwaway.logs(since),
            lambda log: f"'{symbol}' stays in Market Watch:" in log,
            ANSWERED_S,
            "the held-symbol report",
        )
        await asyncio.sleep(3)
        log = "\n".join(journal_after(await throwaway.caught_up_log(since), filled_at))
        assert log.count(f"'{symbol}' stays in Market Watch:") == 1
        assert f"took '{symbol}' out of Market Watch" not in log
        assert symbol in selected_symbols(await throwaway.observations())
    finally:
        positions = (await ask(session, Call.POSITIONS_GET, symbol=symbol)).result
        for position in positions:
            if position.magic == MAGIC:
                quote = (await ask(session, Call.SYMBOL_INFO_TICK, symbol=symbol)).result
                closed = await session.order_send(
                    {
                        "action": mirror.TRADE_ACTION_DEAL,
                        "symbol": symbol,
                        "position": position.ticket,
                        "type": mirror.ORDER_TYPE_SELL,
                        "volume": position.volume,
                        "price": quote.bid,
                        "type_filling": filling,
                        "magic": MAGIC,
                    }
                )
                await owner.first(verdict_of(closed.result.request_id), 30)

        async def remaining():
            return [
                position
                for position in (await ask(session, Call.POSITIONS_GET, symbol=symbol)).result
                if position.magic == MAGIC
            ]

        await until(remaining, lambda rows: not rows, 30, "the certification position's close")


async def test_reconnect_readd_is_removed_in_one_cursor_round(live, throwaway):
    before = len(await throwaway.observations())
    since = time.time()
    await throwaway.cut_network()
    try:
        await asyncio.sleep(20)
    finally:
        await throwaway.restore_network()
    await until(
        lambda: throwaway.logs(since),
        lambda log: re.search(r"\bterminal synchronized with\b", log) is not None,
        240,
        "the terminal's broker synchronization",
    )
    disconnected = [
        row
        for row in (await throwaway.observations())[before:]
        if row.event is ProbeEvent.DISCONNECTED
    ]
    assert disconnected, "the terminal did not observe the network outage"
    rows = await until(
        throwaway.observations,
        lambda rows: any(
            row.event is ProbeEvent.WATCH_SELECTED
            and row.visible
            and row.microseconds >= disconnected[-1].microseconds
            for row in rows[before:]
        ),
        5,
        "the terminal's actual visible re-adds",
    )
    readded = [
        row
        for row in rows[before:]
        if row.event is ProbeEvent.WATCH_SELECTED
        and row.visible
        and row.microseconds >= disconnected[-1].microseconds
    ]
    assert readded
    print(json.dumps({"readded": sorted({row.symbol for row in readded})}))
    for selected in readded:
        rows = await until(
            throwaway.observations,
            lambda rows, selected=selected: any(
                row.event is ProbeEvent.WATCH_GONE
                and row.symbol == selected.symbol
                and row.microseconds >= selected.microseconds
                for row in rows
            ),
            3,
            "the visibly re-added symbol's removal",
        )
        gone = next(
            row
            for row in rows
            if row.event is ProbeEvent.WATCH_GONE
            and row.symbol == selected.symbol
            and row.microseconds >= selected.microseconds
        )
        assert 0 <= gone.microseconds - selected.microseconds <= 3_000_000
    await no_hidden_removal(throwaway, before)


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
        await until(
            throwaway.observations,
            lambda rows: set(old) <= set(listed_charts(rows).values()),
            max(0, case_deadline - time.monotonic()),
            "86 publisher charts",
        )
        await unsubscribe(session, idle)
        await until(
            lambda: throwaway.logs(since),
            lambda log: len(close_backlog(log, idle)[0]) >= 15,
            throwaway.idle_seconds + 10,
            "the ceiling run's idle-close requests",
        )

        async def subscribe_fresh(symbol):
            await session.subscribe(Subscription(Stream.TICKS, symbol))
            return int(time.time() * 1000) / 1000

        acknowledged_at = min(await asyncio.gather(*(subscribe_fresh(symbol) for symbol in fresh)))
        caught_up = await throwaway.caught_up_log(since)
        waiting = close_backlog(caught_up, idle, acknowledged_at=acknowledged_at)[1]
        assert waiting, "the fixture's close backlog already drained at acknowledgement"
        await asyncio.wait_for(
            asyncio.gather(*(publisher_ready(session, symbol) for symbol in fresh)),
            max(0, case_deadline - time.monotonic()),
        )
        log = await until(
            lambda: throwaway.logs(since),
            lambda log: all(f"opened the publisher chart of '{symbol}'" in log for symbol in fresh),
            ANSWERED_S,
            "the ceiling run's ten publisher opens",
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


async def test_restart_loses_an_inflight_read_refuses_outage_and_replays_subscriptions(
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
            5,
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
            await asyncio.wait_for(read, 15)
        began = time.monotonic()
        with pytest.raises(NotSent):
            await asyncio.wait_for(session.request(Call.ACCOUNT_INFO), 0.05)
        assert time.monotonic() - began < 0.05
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
        360,
        "the restarted hub's verified clock",
        interval=1,
    )
    owner.frames.clear()
    owner.handed.clear()
    await owner.first(lambda frame: isinstance(frame, binary.Ticks) and frame.symbol == SYMBOL, 60)
    assert (await ask(session, Call.ACCOUNT_INFO)).result.currency
