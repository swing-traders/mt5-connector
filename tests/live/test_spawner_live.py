"""Native spawner lifecycle on publisher charts."""

import asyncio
import json
import re
import time
from collections import Counter
from contextlib import asynccontextmanager

import pytest
import test_ea_scheduling as scheduling
import test_hub_certification as certification_cases
from certification import (
    SAFETY_TIMEOUT_S,
    ProbeCommand,
    ProbeEvent,
    chart_service,
    journal_event_time,
    listed_charts,
    publisher_ready,
    synced,
    until,
    wait_chart_service,
    with_chart_service,
)

from functional.categories import Category
from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.push_wire import ChartRole, Stream, Subscription

IDENTIFIED = re.compile(r"ticks: chart (\d+) identified as the (\w+) chart of '([^']+)'")
CURSOR = re.compile(r"ticks: chart (\d+) reads as '([^']*)'$")
REFUSED = re.compile(r"refusing a second (\w+) EA for (\S+) from ")


async def restart_probe(control, reloaded):
    try:
        await until(
            control.observations,
            lambda rows: any(
                row.event is ProbeEvent.STOPPED and row.microseconds >= reloaded.microseconds
                for row in rows
            ),
            SAFETY_TIMEOUT_S,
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
    await wait_chart_service(url)
    await control.begin_scenario()
    await with_chart_service(
        url,
        until(
            control.observations,
            lambda rows: len(listed_charts(rows)) == 3,
            300,
            "the preceding case's chart cleanup",
        ),
    )
    await chart_service(url)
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
        # A 4102 sends no chart_failed; the spawner holds the open until adoption or a cursor retry.
        await asyncio.wait_for(
            certification_cases.subscribe(session, held), max(0, deadline - time.monotonic())
        )

        def ready(rows):
            charts = list(listed_charts(rows).values())
            return len(charts) == 3 + count and set(held) <= set(charts)

        await with_chart_service(
            session._config.ws_url,
            until(
                control.observations,
                ready,
                max(0, deadline - time.monotonic()),
                "the requested publisher charts",
            ),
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


@pytest.mark.category(Category.CHART_LOAD)
async def test_twenty_publishers_read_independently_and_close_together(scenario):
    session, _, control, url = scenario
    since = time.time()
    async with publishers(session, control, 20) as (held, _):
        backlog = asyncio.gather(
            *(session.request(calls.Call.SYMBOL_INFO, symbol=held[0]) for _ in range(50))
        )
        try:
            answers = await with_chart_service(
                url,
                asyncio.wait_for(
                    asyncio.gather(
                        *(
                            session.request(calls.Call.SYMBOL_INFO_TICK, symbol=symbol)
                            for symbol in held[1:]
                        )
                    ),
                    SAFETY_TIMEOUT_S,
                ),
            )
            assert len(answers) == 19
            loaded = await with_chart_service(url, asyncio.wait_for(backlog, SAFETY_TIMEOUT_S))
            assert len(loaded) == 50
        finally:
            if not backlog.done():
                backlog.cancel()
            await asyncio.gather(backlog, return_exceptions=True)
    await with_chart_service(
        url,
        until(
            control.observations,
            lambda rows: len(listed_charts(rows)) == 3,
            SAFETY_TIMEOUT_S,
            "the twenty publishers' cleanup",
        ),
    )
    await chart_service(url)
    log = await control.caught_up_log(since)
    assert "pong is overdue" not in log, log


@pytest.mark.category(Category.CHART_LOAD)
async def test_reload_identifies_each_chart_without_duplicate_opens(scenario):
    session, _, control, _ = scenario
    async with publishers(session, control, 30) as (_, candidates):
        before = set(listed_charts(await control.observations()))
        since = time.time()
        reload = await control.command(ProbeCommand.RELOAD_SPAWNER, "")
        await session.subscribe(Subscription(Stream.TICKS, candidates[0]))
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
                SAFETY_TIMEOUT_S,
                "the fresh publisher during cursor identification",
            )
            # The reload unloads the probe; its next listing is what the terminal still lists.
            await restart_probe(control, reload)
            probe_restarted = True
            listing, log = await until(
                listing_and_log,
                all_identified,
                SAFETY_TIMEOUT_S,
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
                    SAFETY_TIMEOUT_S,
                    f"the duplicate publisher chart of {candidates[0]} closing as a stray",
                )
                await publisher_ready(session, candidates[0])
        finally:
            try:
                if not probe_restarted:
                    await restart_probe(control, reload)
            finally:
                await certification_cases.unsubscribe(session, [candidates[0]])


@pytest.mark.category(Category.CHART_LIFECYCLE)
async def test_duplicate_publisher_closes_its_stray(scenario):
    session, _, control, url = scenario
    symbol = (await certification_cases.symbols_for(session, 1, control))[0]
    await certification_cases.subscribe(session, [symbol])
    since = time.time()
    try:
        stray = await control.command(ProbeCommand.OPEN_PUBLISHER, symbol)
        rows = await with_chart_service(
            url,
            until(
                control.observations,
                lambda rows: any(
                    row.event is ProbeEvent.CHART_GONE and row.chart == stray.chart for row in rows
                ),
                SAFETY_TIMEOUT_S,
                "the duplicate publisher's chart disappearance",
            ),
        )
        log = await control.caught_up_log(since)
        assert "refusing a second publisher EA" in log, log
        assert "another EA serves the publisher" in log, log
        assert stray.chart not in listed_charts(rows), rows
    finally:
        await certification_cases.unsubscribe(session, [symbol])
