"""Queue barriers and identity changes during native preparation."""

import asyncio
import logging

import pytest
from ea_wire import decode_to_ea
from native_spawner import native_spawner as native_spawner
from open_order_driver import drive

from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.push_wire import ChartRole


@pytest.mark.parametrize("first", [ChartRole.ACCOUNT, ChartRole.EXECUTION])
async def test_terminal_role_keeps_its_place_ahead_of_publisher(native_spawner, first):
    async with drive(native_spawner, startup=True) as run:
        await run.terminal(first)
        run.open(ChartRole.HISTORY, "H2")
        run.open(ChartRole.HISTORY, "H1")
        run.publisher("P2")
        run.publisher("P1")
        run.sender.set()
        await run.deliver(7, serve=True)

        expected = ["BOOT", "BOOT", "BOOT", "P2", "P1", "H2", "H1"]
        assert run.link.started == expected
        assert run.link.completed == expected
        assert run.native.entered == ["BOOT", "BOOT", "P2", "P1", "H2", "H1"]
        assert run.native.acknowledged[:3] == [
            ("account", "BOOT"),
            ("execution", "BOOT"),
            (first, "BOOT"),
        ]


async def test_history_yields_without_promoting_later_account_or_execution(native_spawner):
    async with drive(native_spawner, startup=True) as run:
        run.open(ChartRole.HISTORY, "H1")
        await run.terminal(ChartRole.ACCOUNT)
        await run.terminal(ChartRole.EXECUTION)
        run.publisher()
        run.sender.set()
        await run.deliver(6, serve=True)

        expected = ["BOOT", "BOOT", "P", "H1", "BOOT", "BOOT"]
        assert run.link.started == expected
        assert run.link.completed == expected
        assert run.native.entered == ["BOOT", "BOOT", "P", "H1"]
        assert run.native.acknowledged == [
            ("account", "BOOT"),
            ("execution", "BOOT"),
            ("publisher", "P"),
            ("history", "H1"),
            ("account", "BOOT"),
            ("execution", "BOOT"),
        ]


@pytest.mark.parametrize("other_publisher", [False, True], ids=["same-symbol", "other-symbol"])
async def test_history_close_blocks_its_symbols_publisher_only(native_spawner, other_publisher):
    async with drive(native_spawner, startup=True) as run:
        run.open(ChartRole.HISTORY, "X")
        await run.close(ChartRole.HISTORY, "S")
        run.publisher("S")
        expected = [
            binary.OpenChart(ChartRole.ACCOUNT, "BOOT"),
            binary.OpenChart(ChartRole.EXECUTION, "BOOT"),
            binary.OpenChart(ChartRole.HISTORY, "X"),
            binary.CloseChart(ChartRole.HISTORY, "S"),
            binary.OpenChart(ChartRole.PUBLISHER, "S"),
        ]
        native_order = ["BOOT", "BOOT", "X", "S"]
        if other_publisher:
            run.open(ChartRole.HISTORY, "Y")
            run.publisher("T")
            expected.insert(2, binary.OpenChart(ChartRole.PUBLISHER, "T"))
            expected.append(binary.OpenChart(ChartRole.HISTORY, "Y"))
            native_order = ["BOOT", "BOOT", "T", "X", "S", "Y"]
        run.sender.set()
        await run.handled_all()
        writes = []
        for _ in expected:
            active = await run.link.started_write()
            writes.append(active.frame)
            await run.link.finish(active)
            await run.native.action("drain")
            await run.native.action("serve")

        assert writes == expected
        assert run.link.completed == [frame.symbol for frame in expected]
        assert run.native.entered == native_order
        assert run.native.closed == ["S"]


async def test_close_and_reopen_during_preparation_reacquires_queue_identity(native_spawner):
    async with drive(native_spawner) as run:
        run.histories()
        await run.deliver(2)
        await run.native.action("drain")
        await run.native.action("serve", "gate symbol_selected H1")
        await run.close(ChartRole.HISTORY, "H1")
        run.open(ChartRole.HISTORY, "H1")
        run.publisher("P1")
        run.publisher("P2")
        await run.deliver(4)
        await run.native.action("continue")
        await run.serve(4)

        assert run.link.started == ["H1", "H2", "H1", "P1", "P2", "H1"]
        assert run.link.completed == ["H1", "H2", "H1", "P1", "P2", "H1"]
        assert run.native.entered == ["P1", "P2", "H2", "H1"]
        assert run.native.closed == ["H1"]


async def test_chart_queue_bound_includes_all_unsent_selections(native_spawner):
    async with drive(native_spawner, startup=True) as run:
        run.histories()
        run.publisher()
        run.sender.set()
        await run.handled_all()
        for _ in range(5):
            active = await run.link.started_write()
            await run.link.finish(active)
        await run.serve(5)

        assert run.link.started == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.link.completed == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.native.entered == ["BOOT", "BOOT", "P", "H1", "H2"]


@pytest.mark.parametrize("started", range(1, 6))
async def test_chart_queue_bound_releases_one_slot_per_started_write(native_spawner, started):
    async with drive(native_spawner, startup=True, queue_bound=5) as run:
        run.histories()
        run.publisher()
        await run.handled_all()
        run.sender.set()
        for _ in range(started - 1):
            await run.link.deliver_one()
        await run.link.started_write()
        for index in range(started):
            run.publisher(f"EXTRA{index}")
        await run.handled_all()
        assert run.link.closed is None

        run.publisher("OVERFLOW")
        await run.handled_all()
        async with asyncio.timeout(10):
            await asyncio.shield(run.connections[run.link])

        assert run.link.closed == (4008, "queue overflow")


async def test_other_ea_connections_keep_fifo(native_spawner):
    async with drive(native_spawner) as run:
        peer = await run.greet(ChartRole.HISTORY, "OTHER")
        frames = []
        for request_id, timeframe in enumerate(
            (mirror.TIMEFRAME_M1, mirror.TIMEFRAME_M5, mirror.TIMEFRAME_M15), 1
        ):
            count, body = calls.encode_arguments(
                calls.CALLS[calls.Call.COPY_RATES_RANGE],
                {"symbol": "OTHER", "timeframe": timeframe, "date_from": 0, "date_to": 0},
            )
            frame = binary.Request(request_id, calls.Call.COPY_RATES_RANGE, count, body)
            frames.append(frame)
            run.consumer.put_frame(frame)
        async with asyncio.timeout(10), peer.sent_changed:
            await peer.sent_changed.wait_for(lambda: len(peer.sent) == 3)

        received = [decode_to_ea(raw) for raw in peer.sent]
        assert [(frame.call, frame.count, frame.arguments) for frame in received] == [
            (frame.call, frame.count, frame.arguments) for frame in frames
        ]


@pytest.mark.parametrize("role", [ChartRole.HISTORY, ChartRole.PUBLISHER])
async def test_request_log_precedes_writes_and_write_logs_mark_boundaries(
    native_spawner, caplog, role
):
    caplog.set_level(logging.INFO)
    async with drive(native_spawner, startup=True) as run:
        run.open(role, "S")
        await run.handled_all()
        requested = f"chart open sent: {role} S"
        starting = f"chart open write starting: {role} S"
        completed = f"chart open write completed: {role} S"
        assert requested in caplog.messages
        assert starting not in caplog.messages
        assert completed not in caplog.messages
        run.sender.set()
        await run.deliver(2)
        active = await run.link.started_write()
        assert starting in caplog.messages
        assert completed not in caplog.messages
        await run.link.finish(active)

        assert caplog.messages.count(requested) == 1
        assert completed in caplog.messages
        assert run.link.started == ["BOOT", "BOOT", "S"]
        assert run.link.completed == ["BOOT", "BOOT", "S"]
