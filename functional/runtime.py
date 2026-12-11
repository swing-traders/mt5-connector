"""Owned Podman containers, redacted process output, and authenticated boot checks."""

import asyncio
import json
import os
import re
import signal
import subprocess
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import ROOT
from .budget import TEARDOWN_RESERVE_S, category_seconds

BASES = "/home/mt5/.wine/drive_c/Program Files/MetaTrader 5/Bases"
PERMISSIONS = "trading allowed: terminal=true, expert=true"
SERVER_SELECTED = "the Login server dropdown selected the requested trade server"


def run_sync(coroutine):
    """Complete a coroutine on a worker's fresh loop, even when the caller has a loop."""
    with ThreadPoolExecutor(max_workers=1) as worker:
        return worker.submit(asyncio.run, coroutine).result()


class Runtime:
    def __init__(self, redact, program="podman"):
        self.redact = redact
        self.program = program
        self.containers = []
        self._restarts = {}
        self.deadline = float(os.environ.get("MT5_FUNCTIONAL_DEADLINE", "inf"))

    def remaining(self, seconds):
        if self.deadline == float("inf"):
            return seconds
        remaining = min(seconds, self.deadline - time.monotonic())
        if remaining <= 0:
            raise TimeoutError("functional category exhausted its work budget")
        return remaining

    def chart_service(self, port):
        try:
            response = urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5)
        except urllib.error.HTTPError as failure:
            response = failure
        with response:
            body = json.load(response)
            if response.status != 200 or not body["result"]["spawner"]:
                raise RuntimeError(f"chart service lost: {self.redact(json.dumps(body))}")

    async def waiting(self, port, awaitable, description, *, seconds=None):
        pending = asyncio.ensure_future(awaitable)
        try:
            try:
                async with asyncio.timeout(
                    self.remaining(category_seconds() if seconds is None else seconds)
                ):
                    while not pending.done():
                        await asyncio.to_thread(self.chart_service, port)
                        await asyncio.wait({pending}, timeout=1)
                    return pending.result()
            except TimeoutError:
                raise TimeoutError(f"{description} exceeded its setup budget") from None
        finally:
            if not pending.done():
                pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    def command(self, *arguments, timeout=60, combined=False):
        done = subprocess.run(
            arguments, capture_output=True, text=True, timeout=timeout, errors="replace"
        )
        if done.returncode:
            print(self.redact(done.stdout + done.stderr), flush=True)
            raise RuntimeError(f"{Path(arguments[0]).name} failed with status {done.returncode}")
        return done.stdout + done.stderr if combined else done.stdout

    def stream(self, arguments, *, env=None, health_port=None):
        seconds = self.remaining(category_seconds())
        stage = Path(arguments[0]).name
        if len(arguments) > 1 and arguments[1].endswith(".py"):
            stage = Path(arguments[1]).name
        process = subprocess.Popen(
            arguments,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
        )
        finished = threading.Event()
        failures = []

        def interrupt():
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=TEARDOWN_RESERVE_S)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

        def watch():
            deadline = time.monotonic() + seconds
            while not finished.wait(1):
                try:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"{stage} exceeded the category work budget")
                    if health_port is not None:
                        self.chart_service(health_port)
                except (RuntimeError, OSError, TimeoutError) as failure:
                    failures.append(failure)
                    interrupt()
                    return

        watcher = threading.Thread(target=watch)
        watcher.start()
        try:
            for line in process.stdout:
                print(self.redact(line), end="", flush=True)
            status = process.wait()
            if failures:
                raise failures[0]
            if status:
                raise RuntimeError(f"{Path(arguments[0]).name} failed with status {status}")
        finally:
            finished.set()
            watcher.join()
            if process.poll() is None:
                interrupt()

    def boot(self, image, name, env_file, *, maxbars=100_000_000, volume=None):
        mounts = ["-v", BASES if volume is None else f"{volume}:{BASES}"]
        if volume is not None:
            self.command(self.program, "volume", "create", "--ignore", volume)
        self.containers.append(name)
        self.command(
            self.program,
            "run",
            "-d",
            "--no-healthcheck",
            "--restart",
            "unless-stopped",
            "--name",
            name,
            "--env-file",
            str(env_file),
            "-e",
            f"MT5_MAX_BARS={maxbars}",
            "-p",
            "127.0.0.1::9000",
            *mounts,
            "--stop-timeout",
            "190",
            image,
            timeout=120,
        )
        return int(self.command(self.program, "port", name, "9000/tcp").strip().rsplit(":", 1)[1])

    def logs(self, name, *, since=None):
        arguments = [self.program, "logs"]
        if since is not None:
            arguments.extend(("--since", since))
        return self.command(*arguments, name, combined=True)

    def observe(self, name):
        inspected = json.loads(
            self.command(self.program, "inspect", "--format", "{{json .}}", name)
        )
        count = inspected["RestartCount"]
        for ordinal in range(self._restarts.get(name, 0) + 1, count + 1):
            print(f"{name}: restart {ordinal}", flush=True)
        self._restarts[name] = count
        return inspected["State"]

    def healthy(self, name, port, *, seconds=600):
        seconds = self.remaining(seconds)
        deadline = time.monotonic() + seconds
        last_startup = "no startup output"
        while time.monotonic() < deadline:
            state = self.observe(name)
            printed = self.logs(name, since=state["StartedAt"])
            for line in printed.splitlines():
                if line.startswith("mt5: "):
                    last_startup = line
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if state["Running"]:
                try:
                    with urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/health", timeout=min(5, remaining)
                    ) as response:
                        if response.status == 200:
                            if SERVER_SELECTED not in printed:
                                raise RuntimeError(
                                    f"{name}: the requested server check did not pass; "
                                    f"last startup: {self.redact(last_startup)}"
                                )
                            return
                except (urllib.error.URLError, ConnectionError, TimeoutError):
                    pass
            time.sleep(min(2, max(0, deadline - time.monotonic())))
        raise RuntimeError(
            f"{name}: the hub did not become healthy within the startup bound; "
            f"last startup: {self.redact(last_startup)}"
        )

    def authorized(self, name, server, *, seconds=600):
        seconds = self.remaining(seconds)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            state = self.observe(name)
            for line in self.logs(name, since=state["StartedAt"]).splitlines():
                authorized = re.search(
                    r"\bNetwork\s+'[0-9]+': authorized on (.+?)(?: through [^\r\n]*)?$", line
                )
                if authorized is not None:
                    actual = authorized.group(1)
                    if actual != server:
                        raise RuntimeError(
                            f"{name}: terminal authorized on {actual!r}; "
                            f"configured MT5_SERVER is {server!r}"
                        )
                    print(self.redact(f"{name}: terminal authorized on {actual}"), flush=True)
                    return
            time.sleep(min(2, max(0, deadline - time.monotonic())))
        raise RuntimeError(
            f"{name}: no terminal Network authorized line within {seconds} s "
            f"for configured MT5_SERVER {server!r}"
        )

    def permissions(self, name, *, seconds=90):
        seconds = self.remaining(seconds)
        deadline = time.monotonic() + seconds
        reported = None
        while time.monotonic() < deadline:
            state = self.observe(name)
            printed = self.logs(name, since=state["StartedAt"]) if state["Running"] else ""
            for line in printed.splitlines():
                if line.startswith("experts: "):
                    flags = re.search(
                        r"trading allowed: terminal=(true|false), expert=(true|false)$", line
                    )
                    if flags is not None:
                        reported = flags.group(0)
                        if reported == PERMISSIONS:
                            print(f"experts: {reported}", flush=True)
                            return
            time.sleep(2)
        raise RuntimeError(
            f"the EA did not report both trading permissions as true; observed: {reported}"
        )

    def stop(self, name, *, force=False):
        self.observe(name)
        self.command(self.program, "stop", "--time", "0" if force else "190", name, timeout=210)

    def start(self, name):
        self.command(self.program, "start", name)

    def cleanup(self):
        failures = []
        for name in self.containers.copy():
            try:
                try:
                    self.stop(name)
                finally:
                    self.command(self.program, "rm", "-f", "-v", name)
                    self.containers.remove(name)
            except (RuntimeError, subprocess.TimeoutExpired) as failure:
                failures.append(type(failure).__name__)
        if failures:
            raise RuntimeError("functional container cleanup failed")
