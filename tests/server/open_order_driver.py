"""Joins the real hub sender to the source-executing spawner at controlled boundaries."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import assert_never

from ea_wire import decode_to_ea, encode_ea
from hub_doubles import Peer, sample, settings
from mirror_samples import CLOCK
from native_spawner import Spawner

from mt5connector.server.wire import binary, calls
from mt5connector.server.wire.push_wire import ChartRole, Stream, Subscription
from mt5connector.server.ws_server import Hub


@dataclass(frozen=True, slots=True)
class Write:
    frame: binary.OpenChart | binary.CloseChart
    release: asyncio.Event = field(default_factory=asyncio.Event)
    completed: asyncio.Event = field(default_factory=asyncio.Event)


class Link:
    """The transport records write entry separately from delivery and completion."""

    remote_address = ("spawner", 0)

    def __init__(self, native: Spawner) -> None:
        self.native = native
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

    def __init__(self, native: Spawner) -> None:
        self.native = native
        self.link = Link(native)
        self.hub = Hub(CLOCK, settings())
        self.consumer = Peer()
        self.sender = asyncio.Event()
        self.handled: list[str] = []
        self.request_id = 0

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
        self.hub._on_frame(self.consumer, binary.encode(frame))
        self.handled.append(symbol)

    def histories(self) -> None:
        self.open(ChartRole.HISTORY, "H1")
        self.open(ChartRole.HISTORY, "H2")

    def publisher(self, symbol: str = "P") -> None:
        self.open(ChartRole.PUBLISHER, symbol)

    async def deliver(self, count: int, *, serve: bool = False) -> None:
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
async def drive(executable: Path, *, startup: bool = False):
    process = await asyncio.create_subprocess_exec(
        str(executable), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE
    )
    native = Spawner(process)
    driver = Driver(native)
    original = driver.hub._send_queued

    async def sender(ws, queue) -> None:
        if ws is driver.link:
            await driver.sender.wait()
        await original(ws, queue)

    driver.hub._send_queued = sender
    tasks = []
    try:
        assert await native.next() == "idle"
        driver.hub._on_frame(driver.consumer, binary.encode(binary.AdapterHello()))
        driver.hub._on_frame(driver.link, encode_ea(binary.EaHello(ChartRole.SPAWNER, "BOOT")))
        tasks = [
            driver.hub._consumers[driver.consumer].outbound.sender,
            driver.hub._eas[driver.link].outbound.sender,
        ]
        driver.hub._gate._verify(sample("BOOT"))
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
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if process.returncode is None:
            if native.at != "idle":
                await native.action("continue")
            await native.command("quit")
            async with asyncio.timeout(10):
                assert await process.wait() == 0
