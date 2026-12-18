"""Busy notices belong to native calls that the spawner actually starts."""

from native_spawner import native_spawner as native_spawner
from open_order_driver import drive

from mt5connector.server.wire.push_wire import ChartRole


async def test_withdrawn_history_open_sends_no_busy_after_preparation(native_spawner):
    async with drive(native_spawner) as run:
        run.open(ChartRole.HISTORY, "H1")
        await run.deliver(1)
        await run.native.action("drain")
        await run.native.action("serve", "gate symbol_selected H1")
        run.native.busy.clear()

        await run.native.deliver("deliver close history H1")
        await run.native.action("continue")

        assert run.native.entered == []
        assert run.native.busy == []
