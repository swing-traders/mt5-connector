"""Native spawner lifecycle and bounded first-tick acceptance."""

import asyncio
import json
import re
import time
from collections import Counter
from contextlib import asynccontextmanager
from enum import StrEnum
from http import HTTPStatus

import pytest
import test_ea_scheduling as scheduling
import test_history_busy as history_busy
import test_hub_certification as certification_cases
from certification import (
    ProbeCommand,
    ProbeEvent,
    health,
    journal_event_time,
    listed_charts,
    probe_epoch,
    synced,
    until,
)
from test_first_tick import (
    test_the_stores_first_tick_is_measured_against_the_m1_frame as native_first_tick_case,
)
from test_hub_live import CLOCK
from test_spawner_premises import premise_terminal as premise_terminal

from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import Stream, Subscription

POLL_SECONDS = 0.016
RELAY_SECONDS = 5
SLOW = re.compile(r"slow tick: (\d+) ms \((PASS_\w+), \d+ ms\), role=spawner")
IDENTIFIED = re.compile(r"ticks: chart (\d+) identified as the (\w+) chart of '([^']+)'")
CURSOR = re.compile(r"ticks: chart (\d+) reads as '([^']*)'$")


class PassStep(StrEnum):
    DRAIN = "PASS_DRAIN"
    OPEN = "PASS_OPEN"
    SYMBOL_SELECT = "PASS_SYMBOL_SELECT"
    CHART_OPEN = "PASS_CHART_OPEN"
    TEMPLATE_APPLY = "PASS_TEMPLATE_APPLY"
    CLOSE = "PASS_CLOSE"
    CURSOR = "PASS_CURSOR"
    RELAY = "PASS_RELAY"
    TICKS = "PASS_TICKS"
    BARS = "PASS_BARS"
    ACCOUNT = "PASS_ACCOUNT"
    HISTORY = "PASS_HISTORY"
    RECONNECT = "PASS_RECONNECT"


async def restart_probe(control, reloaded):
    try:
        await until(
            control.observations,
            lambda rows: any(
                row.event is ProbeEvent.STOPPED and row.microseconds >= reloaded.microseconds
                for row in rows
            ),
            10,
            "the probe's unload at template application",
        )
    except AssertionError:
        print(await control.logs(0), flush=True)
        raise
    print(
        await control.run(
            "exec",
            control.container,
            "python3",
            "-c",
            "import pathlib,sys; p=pathlib.Path(sys.argv[1]); print(p.read_text()); p.unlink()",
            control.probe_file,
        ),
        flush=True,
    )
    print(
        await control.run(
            "exec",
            "--env",
            "DISPLAY=:0",
            control.container,
            "wine",
            "C:\\Python\\python.exe",
            "Z:\\tmp\\probe_gui.py",
            "chart_probe",
            combine_output=True,
        ),
        flush=True,
    )
    rows = await control.observations()
    assert rows[0].chart == reloaded.chart, ("the probe is on the wrong chart", rows[0], reloaded)


@pytest.fixture
async def scenario(premise_terminal, monkeypatch):
    url, control = premise_terminal
    monkeypatch.setattr(scheduling, "HUB_URL", url)
    monkeypatch.setattr(certification_cases, "HUB_URL", url)
    async with observed_scenario(control, url) as value:
        yield value


@asynccontextmanager
async def observed_scenario(control, url):
    await until(
        control.observations,
        lambda rows: len(listed_charts(rows)) == 3,
        300,
        "the preceding case's chart cleanup",
    )
    since = time.time()
    session = scheduling.ObservedSession()
    await session.connect()
    try:
        account = (await synced(session, calls.Call.ACCOUNT_INFO)).result
        assert account.trade_mode == mirror.ACCOUNT_TRADE_MODE_DEMO
        await certification_cases.assert_flat(session)
        yield session, session.received, control, url
    finally:
        try:
            last_busy = {}
            errors = []
            for at, frame in zip(session.received.handed, session.received.frames, strict=True):
                if isinstance(frame, binary.Busy):
                    last_busy[frame.request_id] = (at, frame.bound_s)
                elif isinstance(frame, binary.Answer) and frame.error is not None:
                    errors.append(
                        (at, frame.request_id, frame.error.kind.name, frame.error.message)
                    )
            print(json.dumps({"last_busy": last_busy, "errors": errors[-20:]}), flush=True)
            log = await control.logs(since)
            print(log, flush=True)
        finally:
            await session.disconnect()


@asynccontextmanager
async def pairs(session, control, count, *, extra=False):
    names = await certification_cases.symbols_for(session, count + 2, control)
    held = names[:count]
    publishers = held + (names[count : count + 1] if extra else [])
    jobs = []
    try:
        for symbol in publishers:
            await synced(session, calls.Call.RANGES, symbol=symbol, source=calls.Source.TERMINAL)
            print(json.dumps({"terminal_history_prepared": symbol}), flush=True)
        await asyncio.gather(*(synced(session, calls.Call.RANGES, symbol=s) for s in publishers))
        await asyncio.gather(
            *(session.subscribe(Subscription(Stream.TICKS, s)) for s in publishers)
        )

        async def hold(symbol):
            while True:
                await session.deferring(
                    calls.Call.RANGES, symbol=symbol, source=calls.Source.TERMINAL
                )
                await asyncio.sleep(control.idle_seconds / 3)

        jobs = [asyncio.create_task(hold(s)) for s in held]
        expected = 3 + 2 * count + int(extra)

        def ready(rows):
            for job in jobs:
                if job.done():
                    job.result()
            charts = list(listed_charts(rows).values())
            return len(charts) == expected and all(charts.count(s) == 2 for s in held)

        await until(control.observations, ready, 1200, "the requested publisher/history pairs")
        yield held, names[count + int(extra) :], names[count] if extra else None
    finally:
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await certification_cases.unsubscribe(session, publishers)


async def test_loaded_spawner_passes(scenario):
    session, _, control, url = scenario
    async with pairs(session, control, 47, extra=True) as (held, _, _):
        since = time.time()
        stray = await control.command(ProbeCommand.OPEN_STRAY, held[0])
        now = int(time.time())
        loading = asyncio.create_task(
            synced(
                session,
                calls.Call.COPY_RATES_RANGE,
                symbol=held[0],
                timeframe=mirror.TIMEFRAME_M1,
                date_from=now - 2 * 365 * 86400,
                date_to=now,
                source=calls.Source.TERMINAL,
            )
        )
        try:
            await until(
                control.observations,
                lambda rows: any(
                    row.event is ProbeEvent.CHART_SAMPLE and row.chart_count == 99 for row in rows
                ),
                120,
                "99 listed charts",
            )
            await asyncio.sleep(300)
            status, body = await health(url)
            assert status is HTTPStatus.OK, body
            log = await control.caught_up_log(since)
            assert "pong is overdue" not in log, log
            slow = [(line, SLOW.search(line)) for line in log.splitlines()]
            slow = [(line, match) for line, match in slow if match is not None]
            assert all(int(match[1]) <= 10_000 for _, match in slow), slow
            assert all(
                PassStep(match[2])
                in (PassStep.CHART_OPEN, PassStep.TEMPLATE_APPLY, PassStep.CURSOR)
                for _, match in slow
            ), slow
            assert stray.chart not in listed_charts(await control.observations()), log
        finally:
            loading.cancel()
            await asyncio.gather(loading, return_exceptions=True)


async def test_market_watch_quiet(scenario):
    session, owner, control, _ = scenario
    await certification_cases.test_market_watch_after_chart_gone_within_232ms_plus_slow_pass_time(
        (session, owner), control
    )


async def test_market_watch_loaded(scenario):
    session, _, control, _ = scenario
    async with pairs(session, control, 47, extra=True) as (held, _, extra):
        await control.command(ProbeCommand.OPEN_STRAY, held[0])
        now = int(time.time())
        loading = asyncio.create_task(
            synced(
                session,
                calls.Call.COPY_RATES_RANGE,
                symbol=held[0],
                timeframe=mirror.TIMEFRAME_M1,
                date_from=now - 2 * 365 * 86400,
                date_to=now,
                source=calls.Source.TERMINAL,
            )
        )
        try:
            await until(
                control.observations,
                lambda rows: any(
                    row.event is ProbeEvent.CHART_SAMPLE and row.chart_count == 99 for row in rows
                ),
                120,
                "99 listed charts during the Market Watch case",
            )
            await certification_cases.market_watch_removal(session, control, extra)
        finally:
            loading.cancel()
            await asyncio.gather(loading, return_exceptions=True)


async def test_probe_attachment_after_new_publisher(scenario):
    session, _, control, _ = scenario
    symbol = (await certification_cases.symbols_for(session, 1, control))[0]
    reloaded = await control.command(ProbeCommand.RELOAD_SPAWNER, "")
    try:
        await certification_cases.subscribe(session, [symbol])
        await restart_probe(control, reloaded)
    finally:
        await certification_cases.unsubscribe(session, [symbol])


async def test_reload_identifies_each_chart_in_two_own_passes(scenario):
    session, _, control, _ = scenario
    async with pairs(session, control, 30) as (_, candidates, _):
        before = set(listed_charts(await control.observations()))
        since = time.time()
        reload = await control.command(ProbeCommand.RELOAD_SPAWNER, "")
        expected = before - {reload.chart}
        await session.subscribe(Subscription(Stream.TICKS, candidates[0]))
        acknowledged = time.monotonic()
        acknowledged_at = time.time()
        try:
            log = await until(
                lambda: control.logs(since),
                lambda text: f"publisher EA for {candidates[0]} connected:" in text,
                5,
                "the fresh publisher during cursor identification",
            )
            assert time.monotonic() - acknowledged <= 5, log
            log = await until(
                lambda: control.logs(since),
                lambda text: expected <= {int(m[1]) for m in IDENTIFIED.finditer(text)},
                30,
                "every existing chart's identification",
            )
            visits = Counter()
            identified = Counter()
            restarted = False
            after_ack = False
            for line in log.splitlines():
                if "ticks EA initializing as the spawner" in line:
                    restarted = True
                    visits.clear()
                    identified.clear()
                if not restarted:
                    continue
                visit = CURSOR.search(line)
                identity = IDENTIFIED.search(line)
                if visit is not None:
                    visits[int(visit[1])] += 1
                if identity is not None and int(identity[1]) in expected:
                    chart = int(identity[1])
                    identified[chart] += 1
                    assert visits[chart] == 1, (chart, visits[chart], log)
                    after_ack = after_ack or journal_event_time(line) >= acknowledged_at
            assert all(identified[chart] == 1 for chart in expected), log
            assert after_ack, "the subscription did not overlap chart identification"
            assert "refusing a second" not in log, log
        finally:
            try:
                await restart_probe(control, reload)
            finally:
                await certification_cases.unsubscribe(session, [candidates[0]])


@pytest.mark.parametrize("stray", [False, True], ids=["fresh", "same-symbol-stray"])
async def test_fifteen_closes_and_fresh_open(scenario, stray):
    session, owner, control, _ = scenario
    await certification_cases.test_fifteen_closes_do_not_delay_a_fresh_open(
        (session, owner), control, stray
    )


async def test_duplicate_publisher_closes_its_stray(scenario):
    session, _, control, _ = scenario
    symbol = (await certification_cases.symbols_for(session, 1, control))[0]
    await certification_cases.subscribe(session, [symbol])
    since = time.time()
    try:
        stray = await control.command(ProbeCommand.OPEN_STRAY, symbol)
        await control.command(ProbeCommand.APPLY_PUBLISHER, symbol, argument=stray.chart)
        rows = await until(
            control.observations,
            lambda rows: any(
                row.event is ProbeEvent.CHART_GONE and row.chart == stray.chart for row in rows
            ),
            30,
            "the duplicate publisher's chart disappearance",
        )
        log = await control.caught_up_log(since)
        assert "refusing a second publisher EA" in log, log
        assert "another EA serves the publisher" in log, log
        assert not any(
            (match := SLOW.search(line)) is not None and PassStep(match[2]) is PassStep.OPEN
            for line in log.splitlines()
        ), log
        assert stray.chart not in listed_charts(rows), rows
    finally:
        await certification_cases.unsubscribe(session, [symbol])


async def test_publisher_capacity_latches_and_clears(scenario):
    session, _, control, url = scenario
    names = await certification_cases.symbols_for(session, 100, control)
    wanted = []
    since = time.time()
    try:
        for symbol in names:
            wanted.append(symbol)
            await session.subscribe(Subscription(Stream.TICKS, symbol))
            _, body = await until(
                lambda: health(url),
                lambda result: result[1]["result"]["chart_limit"]
                or result[1]["result"]["chart_count"] >= 3 + len(wanted),
                120,
                "the publisher open or native capacity refusal",
            )
            if body["result"]["chart_limit"]:
                break
        status, body = await health(url)
        assert status is HTTPStatus.OK, body
        assert body["result"]["chart_count"] == 99, body
        assert body["result"]["chart_limit_refused_at"] == 99, body
        log = await control.caught_up_log(since)
        assert "ChartOpen failed: 4105" in log, log
        since = time.time()
        refused = names[len(wanted)]
        wanted.append(refused)
        await session.subscribe(Subscription(Stream.TICKS, refused))
        log = await until(
            lambda: control.logs(since),
            lambda text: f"cannot open '{refused}': the terminal refused a chart at 99" in text,
            5,
            "the latched refusal",
        )
        assert "PASS_CHART_OPEN" not in log, log
        released = wanted[0]
        before = (await control.observations())[-1].microseconds
        await session.unsubscribe(Subscription(Stream.TICKS, released))
        rows = await until(
            control.observations,
            lambda rows: any(
                row.event is ProbeEvent.CHART_GONE
                and row.symbol == released
                and row.microseconds > before
                for row in rows
            ),
            120,
            "the released publisher's disappearance",
        )
        gone = next(
            row
            for row in rows
            if row.event is ProbeEvent.CHART_GONE
            and row.symbol == released
            and row.microseconds > before
        )
        await until(
            lambda: health(url),
            lambda result: not result[1]["result"]["chart_limit"],
            RELAY_SECONDS + POLL_SECONDS,
            "the cleared chart-limit latch",
            interval=0.001,
        )
        cleared = time.time()
        log = await control.caught_up_log(since)
        rows = await control.observations()
        assert cleared - (probe_epoch(log, rows) + gone.microseconds / 1_000_000) <= (
            RELAY_SECONDS + POLL_SECONDS
        ), (gone, cleared, log)
    finally:
        await certification_cases.unsubscribe(session, wanted)


async def test_cold_production_first_tick_matches_native_oracle(scenario, monkeypatch):
    _, _, control, _ = scenario
    observed = scheduling.ObservedSession()
    await observed.connect()
    try:
        symbol = await history_busy.cold_symbol(observed, control)
        since = time.time()
        answer = await synced(observed, calls.Call.RANGES, symbol=symbol)
        oracle = await until(
            lambda: control.first_tick(symbol, from_msc=1),
            lambda value: value["last_error"] == 0,
            1800,
            "the settled first-tick oracle",
        )
        assert answer.result.first_tick > 0
        assert CLOCK.to_broker(answer.result.first_tick) == oracle["first_tick_msc"] // 1000
        log = await control.caught_up_log(since)
        timings = re.findall(r"reads READ_FIRST_TICK .*? in ([0-9.]+) s", log)
        assert timings and all(float(value) <= 10 for value in timings), log
        assert "pong is overdue" not in log, log
        bounds = {
            frame.bound_s for frame in observed.received.frames if isinstance(frame, binary.Busy)
        }
        assert {15, 60} <= bounds <= {15, 60, 16, 35}, bounds
        monkeypatch.setenv("MT5_CERT_FIRST_TICK_SYMBOL", symbol)
        monkeypatch.setenv("MT5_CERT_FIRST_TICK_FROM_MSC", "1")
        await native_first_tick_case((observed, observed.received), control)
        print(
            json.dumps(
                {
                    "symbol": symbol,
                    "first_tick": answer.result.first_tick,
                    "oracle": oracle,
                    "read_seconds": timings,
                }
            ),
            flush=True,
        )
        await history_busy.test_a_fresh_volumes_cold_ranges_survives_under_per_call_busy(
            observed, control
        )
    finally:
        await observed.disconnect()


async def test_paused_history_recovers_within_its_bound(scenario):
    _, _, control, _ = scenario
    observed = scheduling.ObservedSession()
    await observed.connect()
    try:
        await history_busy.test_a_paused_history_call_expires_at_its_own_busy_bound(
            observed, control
        )
    finally:
        await observed.disconnect()


async def test_ceiling_case(scenario, monkeypatch):
    session, owner, control, _ = scenario
    monkeypatch.setenv("MT5_CERT_CEILING", "1")
    await certification_cases.test_read_only_ceiling_45_pairs_15_idle_and_10_fresh(
        (session, owner), control
    )
