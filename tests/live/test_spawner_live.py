"""Native spawner lifecycle on publisher charts."""

import asyncio
import json
import re
import time
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import asdict
from enum import StrEnum
from http import HTTPStatus

import pytest
import test_ea_scheduling as scheduling
import test_hub_certification as certification_cases
from certification import (
    ProbeCommand,
    ProbeEvent,
    health,
    journal_event_time,
    listed_charts,
    probe_epoch,
    publisher_ready,
    synced,
    until,
)

from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import ChartRole, Stream, Subscription

POLL_SECONDS = 0.016
RELAY_SECONDS = 5
SLOW = re.compile(r"slow tick: (\d+) ms \((PASS_\w+), \d+ ms\), role=spawner")
IDENTIFIED = re.compile(r"ticks: chart (\d+) identified as the (\w+) chart of '([^']+)'")
CURSOR = re.compile(r"ticks: chart (\d+) reads as '([^']*)'$")
REFUSED = re.compile(r"refusing a second (\w+) EA for (\S+) from ")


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


def first_listing(rows):
    """The charts of the probe's first complete walk, or None before it has finished one."""
    for index, row in enumerate(rows):
        if row.event is ProbeEvent.CHART_SAMPLE:
            return set(listed_charts(rows[:index]))
    return None


@pytest.fixture
async def scenario(spawner_terminal, monkeypatch):
    url, control = spawner_terminal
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
async def publishers(session, control, count):
    names = await certification_cases.symbols_for(session, count + 2, control)
    held = names[:count]
    deadline = time.monotonic() + 1200
    try:
        # Each publisher's reads re-send an open that got 4102.
        await asyncio.wait_for(
            certification_cases.subscribe(session, held), max(0, deadline - time.monotonic())
        )

        def ready(rows):
            charts = list(listed_charts(rows).values())
            return len(charts) == 3 + count and set(held) <= set(charts)

        await until(
            control.observations,
            ready,
            max(0, deadline - time.monotonic()),
            "the requested publisher charts",
        )
        yield held, names[count:]
    finally:
        await certification_cases.unsubscribe(session, held)


async def never_charted(session, control):
    """The first unused symbol with no bars stored on the terminal's volume."""
    candidates = await certification_cases.symbols_for(session, None, control)
    found = await control.run(
        "exec",
        control.container,
        "python3",
        "-c",
        "import os,sys; "
        "from mt5connector.server.settings import read_hub_settings; "
        "root=read_hub_settings(os.environ).history_store; "
        "print(next(s for s in sys.argv[1:] if not any(root.glob('*/history/'+s+'/*'))))",
        *candidates,
    )
    return found.strip()


def samples_at_99(rows, after):
    return [
        row
        for row in rows
        if row.event is ProbeEvent.CHART_SAMPLE
        and row.chart_count == 99
        and row.microseconds > after
    ]


async def test_loaded_spawner_passes(scenario):
    session, _, control, url = scenario
    async with publishers(session, control, 95):
        stray_symbol = await never_charted(session, control)
        before = (await control.observations())[-1].microseconds
        since = time.time()
        stray = await control.command(ProbeCommand.OPEN_STRAY, stray_symbol)
        await until(
            control.observations,
            lambda rows: bool(samples_at_99(rows, before)),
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
            PassStep(match[2]) in (PassStep.CHART_OPEN, PassStep.TEMPLATE_APPLY, PassStep.CURSOR)
            for _, match in slow
        ), slow
        rows = await control.observations()
        evidence = [asdict(row) for row in samples_at_99(rows, before)]
        print(json.dumps({"stray": stray_symbol, "chart_samples": evidence}), flush=True)
        assert all(row["walk_us"] <= 20_000 for row in evidence), evidence
        assert stray.chart not in listed_charts(rows), log


async def test_market_watch_quiet(scenario):
    session, owner, control, _ = scenario
    await certification_cases.test_market_watch_after_chart_gone_within_232ms_plus_slow_pass_time(
        (session, owner), control
    )


async def test_market_watch_loaded(scenario):
    session, _, control, _ = scenario
    async with publishers(session, control, 95) as (held, _):
        stray_symbol = await never_charted(session, control)
        before = (await control.observations())[-1].microseconds
        await control.command(ProbeCommand.OPEN_STRAY, stray_symbol)
        await until(
            control.observations,
            lambda rows: bool(samples_at_99(rows, before)),
            120,
            "99 listed charts during the Market Watch case",
        )
        await certification_cases.market_watch_removal(session, control, held[-1])


async def test_reload_identifies_each_chart_without_duplicate_opens(scenario):
    session, _, control, _ = scenario
    async with publishers(session, control, 30) as (_, candidates):
        before = set(listed_charts(await control.observations()))
        since = time.time()
        reload = await control.command(ProbeCommand.RELOAD_SPAWNER, "")
        await session.subscribe(Subscription(Stream.TICKS, candidates[0]))
        acknowledged = time.monotonic()
        acknowledged_at = time.time()
        probe_restarted = False

        async def listing_and_log():
            return first_listing(await control.observations()), await control.logs(since)

        def all_identified(state):
            listing, text = state
            return listing is not None and before & listing - {reload.chart} <= {
                int(m[1]) for m in IDENTIFIED.finditer(text)
            }

        try:
            log = await until(
                lambda: control.logs(since),
                lambda text: f"publisher EA for {candidates[0]} connected:" in text,
                60,
                "the fresh publisher during cursor identification",
            )
            assert time.monotonic() - acknowledged <= 60, log
            # The reload unloads the probe; its next listing is what the terminal still lists.
            await restart_probe(control, reload)
            probe_restarted = True
            listing, log = await until(
                listing_and_log,
                all_identified,
                30,
                "every existing chart's identification",
            )
            expected = before & listing - {reload.chart}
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
                    assert visits[chart] >= 1, (chart, visits[chart], log)
                    after_ack = after_ack or journal_event_time(line) >= acknowledged_at
            assert all(identified[chart] >= 1 for chart in expected), log
            assert after_ack, "the subscription did not overlap chart identification"
            # Only the publisher opened during the reload can be opened twice, by a spawner
            # reconnecting before its hello; the hub refuses the second EA and that chart closes
            # as a stray. Every chart listed before the reload had said hello already.
            refusals = {(ChartRole(m[1]), m[2]) for m in REFUSED.finditer(log)}
            assert refusals <= {(ChartRole.PUBLISHER, candidates[0])}, log
            if refusals:

                async def charts_and_log():
                    return listed_charts(await control.observations()), await control.logs(since)

                await until(
                    charts_and_log,
                    lambda state: list(state[0].values()).count(candidates[0]) == 1
                    and f"another EA serves the publisher of '{candidates[0]}'; closing this chart"
                    in state[1],
                    30,
                    f"the duplicate publisher chart of {candidates[0]} closing as a stray",
                )
                await publisher_ready(session, candidates[0])
        finally:
            try:
                if not probe_restarted:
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
        stray = await control.command(ProbeCommand.OPEN_PUBLISHER, symbol)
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
    unused = iter(names)
    baseline = set(listed_charts(await control.observations()))
    wanted = []
    since = time.time()
    try:
        latched = False
        while not latched:
            for symbol in unused:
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
                await publisher_ready(session, symbol)
            else:
                raise AssertionError("the terminal refused no chart before the symbols ran out")
            # A 4102 open's bare chart counts toward the refusal until the spawner closes it.
            await until(
                control.observations,
                lambda rows: Counter(
                    listed for chart, listed in listed_charts(rows).items() if chart not in baseline
                )
                == Counter(wanted[:-1]),
                120,
                "the unallocated charts' cleanup",
            )
            _, body = await health(url)
            latched = body["result"]["chart_limit"]
            if not latched:
                await certification_cases.unsubscribe(session, [wanted.pop()])
        status, body = await health(url)
        assert status is HTTPStatus.OK, body
        assert body["result"]["chart_count"] == 99, body
        assert body["result"]["chart_limit_refused_at"] == 99, body
        log = await control.caught_up_log(since)
        assert "ChartOpen failed: 4105" in log, log
        since = time.time()
        refused = next(unused)
        wanted.append(refused)
        await session.subscribe(Subscription(Stream.TICKS, refused))
        log = await until(
            lambda: control.logs(since),
            lambda text: f"cannot open '{refused}': the terminal refused a chart at 99" in text,
            60,
            "the latched refusal",
        )
        refused_at = next(
            journal_event_time(line)
            for line in log.splitlines()
            if f"cannot open '{refused}': the terminal refused a chart at 99" in line
        )
        assert refused_at is not None, log
        assert 0 <= refused_at - since <= 5, log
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


async def test_ceiling_case(scenario):
    session, owner, control, _ = scenario
    await certification_cases.test_read_only_ceiling_86_publishers_15_idle_and_10_fresh(
        (session, owner), control
    )
