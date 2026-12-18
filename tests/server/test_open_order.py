"""Publisher priority at hub write entry and native ChartOpen entry."""

import pytest
from native_spawner import native_spawner as native_spawner
from open_order_driver import drive

from mt5connector.server.wire import binary
from mt5connector.server.wire.push_wire import ChartRole


@pytest.mark.parametrize("arrival", ["HHP", "HPH", "PHH"])
async def test_unsent_history_yields_at_hub_selection(native_spawner, arrival):
    async with drive(native_spawner, startup=True) as run:
        history = iter(("H1", "H2"))
        for role in arrival:
            if role == "P":
                run.publisher()
            else:
                run.open(ChartRole.HISTORY, next(history))
        run.sender.set()
        await run.deliver(5, serve=True)

        assert run.link.started == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.link.completed == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.native.entered == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.native.completed == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.link.roles[:2] == [ChartRole.ACCOUNT, ChartRole.EXECUTION]
        assert run.native.acknowledged[:2] == [("account", "BOOT"), ("execution", "BOOT")]


@pytest.mark.parametrize(
    "boundary,expected",
    [
        ("gate drained -", ["P", "H1", "H2"]),
        ("gate selection -", ["P", "H1", "H2"]),
        ("gate symbol_select H1", ["P", "H1", "H2"]),
        ("gate symbol_selected H1", ["P", "H1", "H2"]),
        ("gate chart_open H1", ["H1", "P", "H2"]),
        ("gate chart_opened H1", ["H1", "P", "H2"]),
    ],
    ids=[
        "after-drain",
        "after-selection",
        "SymbolSelect-entry",
        "SymbolSelect-return",
        "native-entry",
        "native-completion",
    ],
)
async def test_arrival_at_spawner_boundaries(native_spawner, boundary, expected):
    async with drive(native_spawner) as run:
        run.histories()
        await run.deliver(2)
        if boundary == "gate drained -":
            await run.native.action("drain", boundary)
        else:
            await run.native.action("drain")
            await run.native.action("serve", boundary)
        run.publisher()
        await run.deliver(1)
        await run.native.action("continue")
        if boundary == "gate drained -":
            await run.native.action("serve")
        await run.serve(3)

        assert run.link.started == ["H1", "H2", "P"]
        assert run.link.completed == ["H1", "H2", "P"]
        assert run.native.entered == expected
        assert run.native.completed == expected


async def test_publisher_arriving_during_history_write_precedes_unsent_history(native_spawner):
    async with drive(native_spawner) as run:
        run.open(ChartRole.HISTORY, "H1")
        active = await run.link.started_write()
        run.open(ChartRole.HISTORY, "H2")
        run.publisher()
        await run.link.finish(active)
        await run.native.action("drain")
        await run.native.action("serve")
        await run.deliver(2, serve=True)

        assert run.link.started == ["H1", "P", "H2"]
        assert run.link.completed == ["H1", "P", "H2"]
        assert run.native.entered == ["H1", "P", "H2"]


@pytest.mark.parametrize("arrival", ["HHP", "PHH"])
async def test_received_backlog_uses_spawner_priority(native_spawner, arrival):
    async with drive(native_spawner) as run:
        history = iter(("H1", "H2"))
        received = []
        for role in arrival:
            if role == "P":
                run.publisher()
                received.append("P")
            else:
                symbol = next(history)
                run.open(ChartRole.HISTORY, symbol)
                received.append(symbol)
            await run.deliver(1)
        await run.serve(3)

        assert run.link.started == received
        assert run.link.completed == received
        assert run.native.entered == ["P", "H1", "H2"]


async def test_undelivered_publisher_cannot_recall_a_handed_off_history(native_spawner):
    async with drive(native_spawner) as run:
        run.open(ChartRole.HISTORY, "H1")
        await run.deliver(1)
        run.publisher()
        active = await run.link.started_write()
        run.open(ChartRole.HISTORY, "H2")
        await run.serve(1)
        await run.link.finish(active)
        await run.deliver(1)
        await run.serve(2)

        assert run.link.started == ["H1", "P", "H2"]
        assert run.link.completed == ["H1", "P", "H2"]
        assert run.native.entered == ["H1", "P", "H2"]


async def test_publisher_after_history_completion_precedes_next_history(native_spawner):
    async with drive(native_spawner) as run:
        run.open(ChartRole.HISTORY, "H1")
        await run.deliver(1, serve=True)
        run.open(ChartRole.HISTORY, "H2")
        run.publisher()
        await run.deliver(2, serve=True)

        assert run.link.started == ["H1", "P", "H2"]
        assert run.link.completed == ["H1", "P", "H2"]
        assert run.native.entered == ["H1", "P", "H2"]


async def test_multiple_publishers_and_duplicate_opens_keep_role_fifo(native_spawner):
    async with drive(native_spawner, startup=True) as run:
        run.histories()
        run.publisher("P1")
        run.publisher("P2")
        run.hub.use_chart((ChartRole.PUBLISHER, "P1"))
        run.open(ChartRole.HISTORY, "H1")
        run.sender.set()
        await run.deliver(8)
        await run.serve(6)

        assert run.link.started == ["BOOT", "BOOT", "P1", "P2", "P1", "H1", "H2", "H1"]
        assert run.link.completed == ["BOOT", "BOOT", "P1", "P2", "P1", "H1", "H2", "H1"]
        assert run.native.entered == ["BOOT", "BOOT", "P1", "P2", "H1", "H2"]


async def test_later_publisher_open_does_not_cross_its_close(native_spawner):
    async with drive(native_spawner, startup=True) as run:
        run.histories()
        run.hub._to_ea(run.link, binary.CloseChart(ChartRole.PUBLISHER, "P"))
        run.publisher()
        run.sender.set()
        await run.deliver(6)
        await run.serve(5)

        assert run.link.started == ["BOOT", "BOOT", "H1", "H2", "P", "P"]
        assert run.link.completed == ["BOOT", "BOOT", "H1", "H2", "P", "P"]
        assert run.native.entered == ["BOOT", "BOOT", "P", "H1", "H2"]
        assert run.native.closed == ["P"]


async def test_history_close_during_preparation_withdraws_selected_entry(native_spawner):
    async with drive(native_spawner) as run:
        run.histories()
        await run.deliver(2)
        await run.native.action("drain")
        await run.native.action("serve", "gate symbol_selected H1")
        run.hub._to_ea(run.link, binary.CloseChart(ChartRole.HISTORY, "H1"))
        run.publisher()
        await run.deliver(2)
        await run.native.action("continue")
        await run.serve(3)

        assert run.link.started == ["H1", "H2", "H1", "P"]
        assert run.link.completed == ["H1", "H2", "H1", "P"]
        assert run.native.entered == ["P", "H2"]
        assert run.native.closed == ["H1"]


async def test_unresolved_publisher_does_not_stall_other_symbols(native_spawner):
    async with drive(native_spawner) as run:
        await run.native.action("unresolved P")
        run.histories()
        await run.deliver(2)
        run.publisher()
        await run.deliver(1)
        await run.serve(3)

        assert run.link.started == ["H1", "H2", "P"]
        assert run.link.completed == ["H1", "H2", "P"]
        assert run.native.entered == ["P", "H1", "H2"]
