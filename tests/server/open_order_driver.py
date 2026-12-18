"""Joins the real hub sender to the source-executing spawner at controlled boundaries."""

import asyncio
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import assert_never

import pytest
from ea_wire import decode_to_ea
from hub_doubles import ControlledClock, Peer, sample, settings
from mirror_samples import CLOCK
from native_spawner import Spawner

from mt5connector.server import hub_gate, ws_server
from mt5connector.server.wire import binary, calls
from mt5connector.server.wire.push_wire import ChartRole, Stream, Subscription
from mt5connector.server.ws_server import Hub


@dataclass(frozen=True, slots=True)
class Write:
    frame: binary.OpenChart | binary.CloseChart
    release: asyncio.Event = field(default_factory=asyncio.Event)
    completed: asyncio.Event = field(default_factory=asyncio.Event)


class Link(Peer):
    """The transport records write entry separately from delivery and completion."""

    remote_address = ("spawner", 0)

    def __init__(self, native: Spawner, sender: asyncio.Event) -> None:
        super().__init__()
        self.native = native
        self.sender = sender
        self.writes: asyncio.Queue[Write] = asyncio.Queue()
        self.started: list[str] = []
        self.completed: list[str] = []
        self.roles: list[ChartRole] = []

    async def send(self, raw: bytes) -> None:
        frame = decode_to_ea(raw)
        assert isinstance(frame, binary.OpenChart | binary.CloseChart)
        write = Write(frame)
        self.started.append(frame.symbol)
        self.roles.append(frame.chart_role)
        self.writes.put_nowait(write)
        await self.sender.wait()
        await write.release.wait()
        match frame:
            case binary.OpenChart():
                kind = "open"
            case binary.CloseChart():
                kind = "close"
            case unreachable:
                assert_never(unreachable)
        await self.native.deliver(f"deliver {kind} {frame.chart_role} {frame.symbol}")
        self.completed.append(frame.symbol)
        write.completed.set()

    async def started_write(self) -> Write:
        async with asyncio.timeout(10):
            return await self.writes.get()

    async def finish(self, write: Write) -> None:
        write.release.set()
        async with asyncio.timeout(10):
            await write.completed.wait()

    async def deliver_one(self) -> None:
        await self.finish(await self.started_write())


class Driver:
    """Consumer handling, transport and native progress advance only on test instructions."""

    def __init__(self, native: Spawner, queue_bound: int) -> None:
        self.native = native
        self.sender = asyncio.Event()
        self.link = Link(native, self.sender)
        self.clock = ControlledClock(time.monotonic())
        self.hub = Hub(
            CLOCK,
            settings(
                chart_idle_seconds=1,
                clock_sample_max_age_seconds=1000,
                ea_queue_bound=queue_bound,
            ),
        )
        self.consumer = Peer()
        self.connections: dict[Peer, asyncio.Task[None]] = {}
        self.handled: list[str] = []
        self.request_id = 0

    async def attach(self, peer: Peer) -> None:
        self.connections[peer] = asyncio.create_task(self.hub.handler(peer))
        await self.handled_all(peer)

    async def handled_all(self, peer: Peer | None = None) -> None:
        async with asyncio.timeout(10):
            await (self.consumer if peer is None else peer).waiting.wait()

    async def greet(self, role: ChartRole, symbol: str) -> Peer:
        peer = Peer()
        peer.put_ea(binary.EaHello(role, symbol))
        await self.attach(peer)
        return peer

    async def depart(self, peer: Peer) -> None:
        await peer.close()
        async with asyncio.timeout(10):
            await self.connections.pop(peer)

    async def terminal(self, role: ChartRole) -> None:
        await self.depart(await self.greet(role, "BOOT"))

    async def close(self, role: ChartRole, symbol: str) -> None:
        await self.handled_all()
        self.request_id += 1
        self.consumer.put_frame(
            binary.Unsubscribe(self.request_id, Subscription(Stream.TICKS, symbol))
        )
        await self.handled_all()
        peer = await self.greet(role, symbol)
        self.clock.now += 2
        await self.depart(peer)

    def open(self, role: ChartRole, symbol: str) -> None:
        self.request_id += 1
        match role:
            case ChartRole.PUBLISHER:
                frame = binary.Subscribe(self.request_id, Subscription(Stream.TICKS, symbol))
            case ChartRole.HISTORY:
                count, body = calls.encode_arguments(
                    calls.CALLS[calls.Call.RANGES], {"symbol": symbol}
                )
                frame = binary.Request(self.request_id, calls.Call.RANGES, count, body)
            case ChartRole.ACCOUNT | ChartRole.EXECUTION | ChartRole.SPAWNER:
                raise AssertionError(f"not a consumer chart role: {role}")
            case unreachable:
                assert_never(unreachable)
        self.consumer.put_frame(frame)
        self.handled.append(symbol)

    def histories(self) -> None:
        self.open(ChartRole.HISTORY, "H1")
        self.open(ChartRole.HISTORY, "H2")

    def publisher(self, symbol: str = "P") -> None:
        self.open(ChartRole.PUBLISHER, symbol)

    async def deliver(self, count: int, *, serve: bool = False) -> None:
        await self.handled_all()
        for _ in range(count):
            await self.link.deliver_one()
            if serve:
                await self.native.action("drain")
                await self.native.action("serve")

    async def serve(self, count: int) -> None:
        await self.native.action("drain")
        for _ in range(count):
            await self.native.action("serve")


@asynccontextmanager
async def drive(executable: Path, *, startup: bool = False, queue_bound: int = 10_000):
    process = await asyncio.create_subprocess_exec(
        str(executable), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE
    )
    native = Spawner(process)
    driver = Driver(native, queue_bound)
    with pytest.MonkeyPatch.context() as patch:
        wall = SimpleNamespace(time=time.time, monotonic=driver.clock.monotonic)
        patch.setattr(ws_server, "time", wall)
        patch.setattr(hub_gate, "time", wall)
        try:
            assert await native.next() == "idle"
            driver.consumer.put_frame(binary.AdapterHello())
            await driver.attach(driver.consumer)
            driver.link.put_ea(binary.EaHello(ChartRole.SPAWNER, "BOOT"))
            await driver.attach(driver.link)
            for _ in range(3):
                driver.link.put_ea(sample("BOOT"))
                await driver.handled_all(driver.link)
                driver.clock.now += 500
            if not startup:
                driver.sender.set()
                await driver.deliver(2)
                await driver.serve(2)
                driver.link.started.clear()
                driver.link.completed.clear()
                native.entered.clear()
                native.completed.clear()
            yield driver
        finally:
            print(
                f"handled={driver.handled}; writes={driver.link.started}; "
                f"delivered={driver.link.completed}; native={native.entered}; "
                f"completed={native.completed}; closed={native.closed}"
            )
            for peer in list(driver.connections):
                await driver.depart(peer)
            if process.returncode is None:
                if native.at != "idle":
                    await native.action("continue")
                await native.command("quit")
                async with asyncio.timeout(10):
                    assert await process.wait() == 0
