"""Terminal-free tests of certification's client-side preparation."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from http import HTTPStatus
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from urllib.error import URLError

import pytest
import test_ea_scheduling as scheduling
import test_hub_certification as hub_certification
from certification import (
    ProbeCommand,
    ProbeEvent,
    Throwaway,
    container_log_time,
    journal_after,
    journal_event_time,
    pending_chart_close,
    publisher_ready,
    retained_publisher_closes,
    until,
)
from test_hub_certification import close_backlog
from test_hub_certification import (
    test_restart_loses_an_inflight_read_refuses_outage_and_replays_subscriptions as run_restart,
)

from mt5connector.wire import calls, mirror
from mt5connector.wire.push_wire import ChartRole


@pytest.mark.parametrize(
    "startup_error",
    [URLError("not listening"), ConnectionResetError(104, "reset"), ConnectionRefusedError(111)],
    ids=["url-error", "connection-reset", "connection-refused"],
)
async def test_restart_readiness_retries_startup_disconnects_then_verifies_replay(
    monkeypatch, startup_error
):
    pending = asyncio.get_running_loop().create_future()
    symbol = "TEST"
    session = SimpleNamespace(subscribe=AsyncMock())

    async def request(call, **arguments):
        if call is calls.Call.COPY_TICKS_RANGE:
            return await pending
        raise hub_certification.NotSent("hub is restarting")

    async def kill(*arguments):
        pending.set_exception(hub_certification.ResponseLost("hub was killed"))

    session.request = request
    control = SimpleNamespace(
        container="owned-test", run=AsyncMock(side_effect=kill), start=AsyncMock()
    )
    owner = SimpleNamespace(frames=[object()], handed=[object()], first=AsyncMock())
    monkeypatch.setattr(hub_certification, "SYMBOL", symbol)
    monkeypatch.setattr(hub_certification, "publisher_ready", AsyncMock())
    ask = AsyncMock(return_value=SimpleNamespace(result=SimpleNamespace(currency="USD")))
    monkeypatch.setattr(hub_certification, "ask", ask)
    observed_health = AsyncMock(
        side_effect=[
            (HTTPStatus.OK, {"result": {"pending": [{"role": "history", "symbol": symbol}]}}),
            startup_error,
            (HTTPStatus.SERVICE_UNAVAILABLE, {}),
            (HTTPStatus.OK, {}),
        ]
    )
    monkeypatch.setattr(hub_certification, "health", observed_health)
    bounds = []

    async def promptly(read, accepts, seconds, description, **kwargs):
        bounds.append(seconds)
        return await until(read, accepts, seconds, description, interval=0)

    monkeypatch.setattr(hub_certification, "until", promptly)
    await run_restart((session, owner), control)
    assert bounds == [5, 360]
    assert observed_health.await_count == 4
    control.run.assert_awaited_once_with("kill", "--signal", "KILL", control.container)
    control.start.assert_awaited_once_with()
    owner.first.assert_awaited_once()
    assert owner.frames == [] and owner.handed == []
    assert [call.args[1] for call in ask.await_args_list] == [
        calls.Call.RANGES,
        calls.Call.ACCOUNT_INFO,
    ]


async def test_chart_preparation_waits_until_closing_slots_are_no_longer_counted(monkeypatch):
    entered = asyncio.Event()
    released = asyncio.Event()
    observations = [
        SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=index, symbol=f"S{index}")
        for index in range(3)
    ]
    control = SimpleNamespace(
        idle_seconds=2, observations=AsyncMock(side_effect=lambda: list(observations))
    )
    status = SimpleNamespace(trade_allowed=False)
    monkeypatch.setattr(scheduling, "ask", AsyncMock(return_value=SimpleNamespace(result=status)))
    monkeypatch.setattr(
        scheduling, "symbols_for", AsyncMock(return_value=[f"S{i}" for i in range(12)])
    )
    monkeypatch.setattr(scheduling, "subscribe", AsyncMock())
    monkeypatch.setattr(scheduling, "unsubscribe", AsyncMock())
    observed_health = AsyncMock(return_value=(HTTPStatus.OK, {"result": {"chart_count": 4}}))
    monkeypatch.setattr(scheduling, "health", observed_health)

    async def quickly(read, accepts, seconds, description, **kwargs):
        return await until(read, accepts, 1, description, interval=0.001)

    monkeypatch.setattr(scheduling, "until", quickly)
    session = AsyncMock()

    async def deferred(*args, **kwargs):
        await released.wait()

    session.deferring.side_effect = deferred

    async def prepare():
        async with scheduling.loaded_charts(session, control, 1):
            entered.set()
            await released.wait()

    pending = asyncio.create_task(prepare())
    try:
        await until(lambda: asyncio.sleep(0, result=observed_health.await_count), bool, 1, "health")
        await asyncio.sleep(0.01)
        assert not entered.is_set(), "a closing reservation was mistaken for a listed chart"
        observations.append(SimpleNamespace(event=ProbeEvent.CHART_ADDED, chart=3, symbol="S3"))
        await asyncio.wait_for(entered.wait(), 1)
    finally:
        released.set()
        await asyncio.gather(pending)


async def test_publisher_preparation_keeps_the_sessions_deferral_lifetime():
    entered = asyncio.Event()
    released = asyncio.Event()
    answer = object()

    async def deferred(call, **arguments):
        entered.set()
        await released.wait()
        return answer

    session = AsyncMock()
    session.deferring.side_effect = deferred
    pending = asyncio.create_task(publisher_ready(session, "TEST"))
    try:
        await entered.wait()
        assert not pending.done()
        released.set()
        assert await pending is answer
        session.deferring.assert_awaited_once_with(calls.Call.SYMBOL_INFO_TICK, symbol="TEST")
    finally:
        if not pending.done():
            pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


async def test_fresh_publisher_selection_excludes_the_history_resync_symbol(monkeypatch):
    listing = [
        SimpleNamespace(name=symbol, trade_mode=mirror.SYMBOL_TRADE_MODE_FULL)
        for symbol in ("HISTORY", "OTHER")
    ]
    monkeypatch.setattr(
        hub_certification, "ask", AsyncMock(return_value=SimpleNamespace(result=listing))
    )
    monkeypatch.setattr(hub_certification, "SYMBOL", "SPAWNER")
    control = SimpleNamespace(
        resync_symbol="HISTORY",
        observations=AsyncMock(return_value=[]),
        logs=AsyncMock(return_value=""),
    )
    assert await hub_certification.symbols_for(object(), 1, control) == ["OTHER"]


async def test_overlap_is_verified_while_the_canonical_history_read_is_deferred(monkeypatch):
    resumed = asyncio.Event()
    subscribed = asyncio.Event()
    reader = asyncio.StreamReader()
    reader.feed_data(b"INFO chart close pending: history HISTORY\n")
    log = "\n".join(
        [
            "INFO re-sync of HISTORY: due",
            "INFO chart close pending: history HISTORY",
            "INFO chart open sent: publisher OTHER",
            "INFO the spawner opened the publisher chart of OTHER",
            "INFO chart close answered: history HISTORY",
        ]
    )

    @asynccontextmanager
    async def follow_logs(since):
        yield reader

    async def history(*args, **kwargs):
        await resumed.wait()
        return SimpleNamespace(result=SimpleNamespace(first_tick=1))

    async def subscribe(*args):
        subscribed.set()

    session = SimpleNamespace(deferring=history, subscribe=subscribe, unsubscribe=AsyncMock())
    control = SimpleNamespace(
        resync_symbol="HISTORY",
        container="owned-test",
        run=AsyncMock(return_value='{"files": [], "recorded": false}'),
        follow_logs=follow_logs,
        logs=AsyncMock(return_value=log),
        history_snapshot=AsyncMock(return_value={}),
    )
    monkeypatch.setattr(hub_certification, "symbols_for", AsyncMock(return_value=["OTHER"]))
    pending = asyncio.create_task(
        hub_certification.test_a_resyncs_own_teardown_does_not_hold_another_symbols_open(
            (session, object()), control
        )
    )
    try:
        await asyncio.wait_for(subscribed.wait(), 1)
        control.logs.assert_awaited_once()
    finally:
        resumed.set()
        await pending


def test_pending_close_log_is_keyed_by_role_and_symbol_and_reopens_after_a_new_send():
    log = "\n".join(
        [
            "INFO chart close pending: history EURUSD",
            "INFO chart close pending: publisher EURUSD",
            "INFO chart close answered: publisher EURUSD",
            "INFO chart close answered: history EURUSD.a",
        ]
    )
    assert pending_chart_close(log, ChartRole.HISTORY, "EURUSD")
    assert not pending_chart_close(log, ChartRole.PUBLISHER, "EURUSD")
    log += "\nINFO chart close answered: history EURUSD"
    assert not pending_chart_close(log, ChartRole.HISTORY, "EURUSD")
    log += "\nINFO chart close pending: history EURUSD"
    assert pending_chart_close(log, ChartRole.HISTORY, "EURUSD")


async def test_log_follower_is_closed_with_its_fixture(monkeypatch):
    reader = asyncio.StreamReader()
    reader.feed_data(b"hub event\n")
    process = SimpleNamespace(
        stdout=reader, returncode=None, terminate=MagicMock(), wait=AsyncMock(return_value=0)
    )
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    control = object.__new__(Throwaway)
    control.runtime = "runtime"
    control.container = "owned-test"
    control.log_file = None
    async with control.follow_logs(123) as stream:
        assert await stream.readline() == b"hub event\n"
        process.terminate.assert_not_called()
    process.terminate.assert_called_once_with()
    process.wait.assert_awaited_once_with()
    assert spawn.call_args.args == (
        "runtime",
        "logs",
        "--follow",
        "--timestamps",
        "--since",
        "123",
        "owned-test",
    )


async def test_file_log_follower_waits_for_a_complete_new_record_and_closes(tmp_path, monkeypatch):
    line = b"2026-11-21T00:00:01+00:00 stderr F chart close pending: history TEST\n"
    path = tmp_path / "container.log"
    path.write_bytes(b"2026-11-20T00:00:00+00:00 stderr F old record\n" + line[:30])
    wrong = asyncio.StreamReader()
    wrong.feed_data(b"runtime log arrived late\n")
    process = SimpleNamespace(
        stdout=wrong, returncode=None, terminate=MagicMock(), wait=AsyncMock(return_value=0)
    )
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    control = object.__new__(Throwaway)
    control.runtime = "runtime"
    control.container = "owned-test"
    control.log_file = path
    since = datetime(2026, 11, 21, tzinfo=UTC).timestamp()
    async with control.follow_logs(since) as stream:
        pending = asyncio.create_task(stream.readline())
        await asyncio.sleep(0)
        with path.open("ab") as file:
            file.write(line[30:])
        assert await asyncio.wait_for(pending, 1) == line
    with pytest.raises(ValueError, match="closed file"):
        await stream.readline()


async def test_container_logs_keep_hub_stderr_with_terminal_stdout(monkeypatch):
    process = SimpleNamespace(
        communicate=AsyncMock(return_value=(b"terminal line\nhub line\n", None)),
        returncode=0,
    )
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    control = object.__new__(Throwaway)
    control.runtime = "runtime"
    control.container = "owned-test"

    assert await control.logs(123) == "terminal line\nhub line\n"
    assert spawn.call_args.kwargs["stderr"] is asyncio.subprocess.STDOUT
    assert spawn.call_args.args == (
        "runtime",
        "logs",
        "--timestamps",
        "--since",
        "123",
        "owned-test",
    )


def test_journal_boundary_uses_event_time_after_subscription_acknowledgement():
    delivered = "2026-11-20T05:54:27.067377+10:00 experts: AA\t0\t"
    log = "\n".join(
        [
            f"{delivered}19:54:26.{millis}\tticks (OLD,M1)\tticks: closed the publisher chart"
            for millis in ("470", "500", "531")
        ]
        + [f"{delivered}19:54:26.655\tticks (FRESH,M1)\tticks: opened the publisher chart"]
    )
    acknowledged = datetime(2026, 11, 19, 19, 54, 26, 541000, tzinfo=UTC).timestamp()
    assert journal_after(log, acknowledged) == [log.splitlines()[-1]]


def test_delayed_journal_delivery_across_midnight_keeps_the_previous_day():
    line = (
        "2026-11-20T00:00:01+00:00 experts: AA\t0\t23:59:59.999\t"
        "ticks (SYMBOL,M1)\tticks: closed the publisher chart"
    )
    assert (
        journal_event_time(line)
        == datetime(2026, 11, 19, 23, 59, 59, 999000, tzinfo=UTC).timestamp()
    )


def test_acknowledged_backlog_uses_caught_up_event_times_and_excludes_later_requests():
    log = "\n".join(
        [
            "2026-11-19T19:54:26.100Z INFO: the publisher chart of FIRST "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:26.100Z INFO: the publisher chart of SECOND "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:26.600Z INFO: the publisher chart of LATE "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:27Z experts: AA\t0\t19:54:26.531\t"
            "ticks (FIRST,M1)\tticks: closed the publisher chart of 'FIRST'",
            "2026-11-19T19:54:27Z experts: AA\t0\t19:54:26.700\t"
            "ticks (SECOND,M1)\tticks: closed the publisher chart of 'SECOND'",
        ]
    )
    acknowledged = datetime(2026, 11, 19, 19, 54, 26, 541000, tzinfo=UTC).timestamp()
    requested, waiting = close_backlog(
        log, ["FIRST", "SECOND", "LATE"], acknowledged_at=acknowledged
    )
    assert requested == {(ChartRole.PUBLISHER, "FIRST"), (ChartRole.PUBLISHER, "SECOND")}
    assert waiting == {(ChartRole.PUBLISHER, "SECOND")}


def test_retained_closes_include_renewals_and_expire_at_the_owning_bound():
    log = "\n".join(
        [
            "2026-11-19T19:54:26Z INFO: the publisher chart of FIRST "
            "out of use for 2 s: closing it",
            "2026-11-19T19:54:49Z WARNING: the publisher chart of RENEWED neither closed nor was "
            "kept within 30 s: closing it again",
            "2026-11-19T19:54:49Z INFO: publisher EA for LEFT "
            "left its chart out of use: closing it",
            "2026-11-19T19:54:00Z INFO: the publisher chart of OLD out of use for 2 s: closing it",
        ]
    )
    now = datetime(2026, 11, 19, 19, 54, 50, tzinfo=UTC).timestamp()
    assert retained_publisher_closes(log, now, 30) == {"FIRST", "RENEWED", "LEFT"}


def test_close_backlog_does_not_treat_a_renewal_as_a_new_idle_close():
    log = (
        "2026-11-19T19:54:49Z WARNING: the publisher chart of RETAINED neither closed nor "
        "was kept within 30 s: closing it again"
    )
    assert close_backlog(log, ["RETAINED"]) == (set(), set())


def test_log_time_refuses_a_timestamp_without_its_timezone():
    with pytest.raises(ValueError, match="timestamp has no timezone"):
        container_log_time("2026-11-19T19:54:26 INFO: a hub event")


async def test_a_closed_terminal_trade_session_is_a_normal_candidate_refusal():
    control = object.__new__(Throwaway)
    control.command = AsyncMock(return_value=SimpleNamespace(token="session"))
    control.observations = AsyncMock(
        return_value=[SimpleNamespace(token="session", event=ProbeEvent.TRADE_CLOSED)]
    )
    assert await control.trade_session_open("SYMBOL") is False
    control.command.assert_awaited_once_with(ProbeCommand.TRADE_SESSION, "SYMBOL")


async def test_first_tick_probe_keeps_native_time_and_error_facts(monkeypatch):
    control = object.__new__(Throwaway)
    control.container = "owned-test"
    control.control_file = "/probe/commands.tsv"
    control.probe_file = "/probe/rows.tsv"
    monkeypatch.setattr("certification.time.monotonic_ns", lambda: 42)
    rows = (
        "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
        "\tvalue\tlast_error\tchart_count\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
        "0\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
        "1\tFIRST_TICK\tTEST\t0\t0\t0\t0\t0\t42\t1700463480123\t4403\t0\t0\t0\t0\t0\t0\t0\n"
        "2\tSTORE_FIRST\tTEST\t0\t0\t0\t0\t0\t42\t1700438400\t0\t0\t0\t0\t0\t0\t0\t0\n"
        "3\tFRAME_FIRST\tTEST\t0\t0\t0\t0\t0\t42\t1700463480\t0\t0\t0\t0\t0\t0\t0\t0\n"
        "4\tACK\tTEST\t0\t0\t0\t0\t0\t42\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
    )
    control.run = AsyncMock(return_value=rows)
    facts = await control.first_tick("TEST", from_msc=1700438400000)
    assert facts == {
        "from_msc": 1700438400000,
        "first_tick_msc": 1700463480123,
        "store_first": 1700438400,
        "frame_first": 1700463480,
        "last_error": 4403,
    }
    assert control.run.call_args_list[0].kwargs["input_text"] == "42\t9\tTEST\t1700438400000\n"


async def test_a_failed_stray_reports_its_native_error_and_chart_count():
    control = object.__new__(Throwaway)
    control.container = "owned-test"
    control.probe_file = "/probe/rows.tsv"
    control.run = AsyncMock(
        return_value=(
            "microseconds\tevent\tsymbol\tchart\tselected\tvisible\tpositions\torders\ttoken"
            "\tvalue\tlast_error\tchart_count"
            "\twalk_us\tsymbol_us\tcopied\tfrom_msc\tto_msc\telapsed_us\n"
            "0\tSTART\t\t0\t0\t0\t0\t0\t\t0\t0\t0\t0\t0\t0\t0\t0\t0\n"
            "1\tFAILED\tTEST\t0\t0\t0\t0\t0\t42\t0\t4101\t99\t0\t0\t0\t0\t0\t0\n"
        )
    )
    with pytest.raises(AssertionError, match="last_error=4101, chart_count=99"):
        await control.observations()
