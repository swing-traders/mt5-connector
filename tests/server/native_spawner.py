"""Runs the shipped spawner bodies with gated socket and terminal calls."""

import asyncio
import re
import subprocess
from pathlib import Path

import pytest

from tests.server.native_history import EA, _cpp

FUNCTIONS = (
    "OnChartFrame",
    "QueueChartFrame",
    "ForgetChartFrame",
    "PrepareOpen",
    "NextChartOpen",
    "ServeChartFrame",
    "OpenChart",
    "CreateChart",
    "ReadHub",
)
MAIN = """
int main() {
    string line;
    std::cout << "idle" << std::endl;
    while (std::getline(std::cin, line)) {
        if (line == "quit") return 0;
        if (line.rfind("deliver ", 0) == 0) Deliver(line);
        else if (line.rfind("unresolved ", 0) == 0) Configure(line);
        else if (line == "drain") ReadHub();
        else if (line == "serve") ServeChartFrame();
        else return 2;
        std::cout << "idle" << std::endl;
    }
}
"""


def compile_spawner(directory: Path, mutation: tuple[str, str] | None = None) -> Path:
    source = EA.read_text()
    if mutation is not None:
        before, after = mutation
        assert source.count(before) == 1
        source = source.replace(before, after)
    bodies = []
    signatures = []
    for name in FUNCTIONS:
        found = re.search(rf"^(?:void|bool|int) {name}\([^{{]*?\)\n\{{", source, re.M)
        if found is None:
            assert name == "NextChartOpen"
            continue
        depth = 1
        end = found.end()
        while depth:
            depth += (source[end] == "{") - (source[end] == "}")
            end += 1
        body = source[found.start() : end]
        signatures.append(body[: body.index("{")].strip() + ";")
        if name == "ReadHub":
            body = body.replace("{", '{\n    Gate("drain");', 1)
        bodies.append(_cpp(body).replace("msg.getData", "msg->getData"))
    path = directory / "spawner.cpp"
    path.write_text('#include "native_spawner.hpp"\n' + "\n".join(signatures + bodies) + MAIN)
    executable = directory / "spawner"
    subprocess.run(
        [
            "c++",
            "-std=c++17",
            "-O0",
            "-D_GLIBCXX_ASSERTIONS",
            "-I",
            str(Path(__file__).parent),
            str(path),
            "-o",
            str(executable),
        ],
        check=True,
        timeout=60,
    )
    return executable


@pytest.fixture(scope="session")
def native_spawner(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return compile_spawner(tmp_path_factory.mktemp("native-spawner"))


class Spawner:
    """Drives one native process, retaining each observed boundary and native call."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self.process = process
        self.at = "idle"
        self.entered: list[str] = []
        self.completed: list[str] = []
        self.closed: list[str] = []
        self.acknowledged: list[tuple[str, str]] = []
        self.busy: list[int] = []
        self.trace: list[str] = []

    async def command(self, text: str) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write((text + "\n").encode())
        await self.process.stdin.drain()

    async def next(self) -> str:
        assert self.process.stdout is not None
        while True:
            async with asyncio.timeout(10):
                line = (await self.process.stdout.readline()).decode().strip()
            assert line, f"native spawner exited {self.process.returncode}"
            self.trace.append(line)
            if line.startswith("busy "):
                self.busy.append(int(line.split()[1]))
            elif line.startswith("opened "):
                self.completed.append(line.split()[1])
            elif line.startswith("closed "):
                self.closed.append(line.split()[1])
            elif line.startswith("ack "):
                _, role, symbol = line.split()
                self.acknowledged.append((role, symbol))
            else:
                if line.startswith("gate chart_open "):
                    self.entered.append(line.split()[2])
                self.at = line
                return line

    async def reach(self, boundary: str = "idle") -> None:
        while await self.next() != boundary:
            assert self.at != "idle", f"did not reach {boundary}: {self.trace}"
            await self.command("continue")

    async def action(self, command: str, boundary: str = "idle") -> None:
        await self.command(command)
        await self.reach(boundary)

    async def deliver(self, command: str) -> None:
        await self.command(command)
        if self.at == "idle":
            assert await self.next() == "idle"
