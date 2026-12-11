"""Build the checkout and certify its categories on the configured demo login."""

import argparse
import asyncio
import fcntl
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

from . import ROOT, execution_burst, history
from .budget import work_deadline
from .categories import Category, declared_categories
from .certify import ACCEPTED, CALL_SECONDS, MAGIC, SETTLE_SECONDS, CertificationError, certify
from .evidence import save_logs
from .runtime import Runtime
from .session import connected
from .settings import Redactor, load, write

SPAWNER_TERMINAL = "MT5_FUNCTIONAL_SPAWNER_TERMINAL"
OWN_MAGICS = frozenset({MAGIC, 7_114_001, *(execution_burst.MAGIC + node for node in range(5))})


async def round_trip(runtime, port, values):
    from mt5connector.wire import calls

    session = await connected(runtime, port)
    try:
        account = (
            await asyncio.wait_for(session.deferring(calls.Call.ACCOUNT_INFO), CALL_SECONDS)
        ).result
        runtime.redact.hide(account.name, account.company)
        await certify(
            session,
            login=int(values["MT5_LOGIN"]),
            server=values["MT5_SERVER"],
            symbol=values["MT5_LIVE_HUB_SYMBOL"],
            report=lambda message: print(runtime.redact(message), flush=True),
        )
    finally:
        await session.disconnect()
    print("Minimum-lot market buy closed; login flat with no orders.", flush=True)


async def prime(runtime, port, symbol):
    from mt5connector.wire import calls

    print(f"Requesting settled {symbol} history ranges.", flush=True)
    session = await connected(runtime, port)
    try:
        await runtime.waiting(
            port, session.deferring(calls.Call.RANGES, symbol=symbol), f"{symbol} history prime"
        )
    finally:
        await asyncio.wait_for(session.disconnect(), CALL_SECONDS)


async def flatten_own(session, report):
    from mt5connector.wire import calls, mirror
    from mt5connector.wire.push_wire import CommandSide

    orders = (await asyncio.wait_for(session.deferring(calls.Call.ORDERS_GET), CALL_SECONDS)).result
    for order in orders:
        if order.magic in OWN_MAGICS:
            answer = await asyncio.wait_for(
                session.deferring(
                    calls.Call.CANCEL,
                    symbol=order.symbol,
                    magic=order.magic,
                    tickets=(order.ticket,),
                ),
                CALL_SECONDS,
            )
            if any(row.result["retcode"] not in ACCEPTED for row in answer.result):
                raise CertificationError("own order cancellation was rejected")
            report(f"Cancelled order {order.ticket}, magic {order.magic}.")
    positions = (
        await asyncio.wait_for(session.deferring(calls.Call.POSITIONS_GET), CALL_SECONDS)
    ).result
    for position in positions:
        if position.magic in OWN_MAGICS:
            if position.type == mirror.POSITION_TYPE_BUY:
                side = CommandSide.SELL
            else:
                side = CommandSide.BUY
            answer = await asyncio.wait_for(
                session.deferring(
                    calls.Call.CLOSE,
                    symbol=position.symbol,
                    magic=position.magic,
                    comment="",
                    position=position.identifier,
                    side=side,
                    volume=position.volume,
                    deviation=50,
                ),
                CALL_SECONDS,
            )
            if any(row.result["retcode"] not in ACCEPTED for row in answer.result):
                raise CertificationError("own position close was rejected")
            report(f"Closed position {position.identifier}, magic {position.magic}.")
    async with asyncio.timeout(SETTLE_SECONDS):
        while True:
            positions = (
                await asyncio.wait_for(session.deferring(calls.Call.POSITIONS_GET), CALL_SECONDS)
            ).result
            orders = (
                await asyncio.wait_for(session.deferring(calls.Call.ORDERS_GET), CALL_SECONDS)
            ).result
            if any(row.magic not in OWN_MAGICS for row in (*positions, *orders)):
                raise CertificationError("the login holds foreign positions or orders")
            if not positions and not orders:
                report("Final login state: flat, no orders.")
                return
            await asyncio.sleep(0.25)


async def confirm_flat(runtime, port):
    from mt5connector.wire import calls, mirror

    session = await connected(runtime, port)
    try:
        account = (
            await asyncio.wait_for(session.deferring(calls.Call.ACCOUNT_INFO), CALL_SECONDS)
        ).result
        runtime.redact.hide(account.name, account.company)
        if account.trade_mode != mirror.ACCOUNT_TRADE_MODE_DEMO:
            raise CertificationError("certification requires a demo login")
        await flatten_own(session, lambda message: print(runtime.redact(message), flush=True))
    finally:
        await session.disconnect()


def available_port():
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        return available.getsockname()[1]


def selects(arguments, environment):
    collected = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", *arguments],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=300,
    )
    if collected.returncode not in (0, 5):
        raise RuntimeError(collected.stdout + collected.stderr)
    return collected.returncode == 0


@dataclass
class Job:
    values: dict
    runtime: Runtime
    image: str
    stem: str
    output: Path
    environment: dict
    env_file: Path
    pytest_args: tuple
    tested: bool = False

    def main(self, category):
        name = f"{self.stem}-{category}-main"
        port = self.runtime.boot(
            self.image, name, self.env_file, volume="mt5-functional-main-bases"
        )
        self.runtime.authorized(name, self.values["MT5_SERVER"])
        self.runtime.healthy(name, port)
        return name, port

    def flatten(self, port):
        asyncio.run(confirm_flat(self.runtime, port))

    def permissions(self, name):
        self.runtime.permissions(name)

    def round_trip(self, port):
        asyncio.run(round_trip(self.runtime, port, self.values))

    def prime(self, port):
        asyncio.run(prime(self.runtime, port, self.values["MT5_LIVE_HUB_SYMBOL"]))

    def live_and_capped(self, category, seed, port, owned):
        name = f"{self.stem}-{category}-live"
        capture = self.output / category / "live"
        owned.append(name)
        self.runtime.stream(
            [
                sys.executable,
                "tests/live/prepare_live.py",
                "--image",
                self.image,
                "--seed-container",
                seed,
                "--name",
                name,
                "--output",
                str(capture),
            ],
            env=self.environment,
            health_port=port,
        )
        recorded = json.loads((capture / "provenance.json").read_text())
        capped = f"{self.stem}-{category}-capped"
        capped_port = self.runtime.boot(
            self.image,
            capped,
            self.env_file,
            maxbars=recorded["cap"]["requested"],
            volume=recorded["capped_volume"],
        )
        self.runtime.authorized(capped, self.values["MT5_SERVER"])
        self.runtime.healthy(capped, capped_port)
        self.runtime.permissions(capped)
        self.prime(capped_port)
        return {
            **self.environment,
            "MT5_LIVE_HUB_URL": f"ws://127.0.0.1:{port}",
            "MT5_LIVE_CAPPED_HUB_URL": f"ws://127.0.0.1:{capped_port}",
            "MT5_LIVE_PREPARED_DIR": str(capture),
        }

    def candidate(self, category, seed, owned, *, shortened):
        stage = "shortened" if shortened else "history"
        name = f"{self.stem}-{stage}"
        capture = self.output / category / stage
        port = available_port()
        owned.append(name)
        arguments = [
            sys.executable,
            "tests/live/prepare_tickgen.py",
            "--image",
            self.image,
            "--seed-container",
            seed,
            "--name",
            name,
            "--port",
            str(port),
            "--output",
            str(capture.relative_to(ROOT)),
        ]
        if shortened:
            arguments.append("--shorten-cache")
        self.runtime.stream(
            arguments,
            env=self.environment,
            health_port=int(self.environment["MT5_MAIN_PORT"]),
        )
        return name, {
            **self.environment,
            "MT5_LIVE_HUB_URL": f"ws://127.0.0.1:{port}",
            "MT5_TICK_RAW_DIR": str(capture),
            "MT5_TICK_ACCEPTANCE_REQUIRED": "1",
        }

    def gap(self, category, owned):
        name = f"{self.stem}-gap"
        capture = self.output / category / "gap"
        port = available_port()
        owned.append(name)
        self.runtime.stream(
            [
                sys.executable,
                "tests/live/prepare_gap.py",
                "--image",
                self.image,
                "--name",
                name,
                "--port",
                str(port),
                "--output",
                str(capture),
                "--env-file",
                str(self.env_file),
            ],
            env=self.environment,
        )
        return port, {
            **self.environment,
            "MT5_GAP_PREPARED_DIR": str(capture),
            "MT5_TICK_ACCEPTANCE_REQUIRED": "1",
        }

    def pytest(self, category, stage, paths, environment):
        named = [argument for argument in self.pytest_args if argument.startswith("tests/")]
        options = [argument for argument in self.pytest_args if argument not in named]
        selected = [
            argument
            for argument in named
            if any(
                argument.split("::")[0] == path or argument.split("::")[0].startswith(path + "/")
                for path in paths
            )
        ]
        arguments = [
            *(selected or paths),
            *options,
            "--category",
            category,
            "-v",
            "--tb=short",
        ]
        ran_pytest = False
        try:
            if named and not selected:
                matched = False
            else:
                matched = selects(arguments, environment)
            if matched:
                (self.output / category / stage).mkdir(parents=True, exist_ok=True)
                ran_pytest = True
                self.runtime.stream(
                    [
                        sys.executable,
                        "-m",
                        "pytest",
                        *arguments,
                        "--basetemp",
                        str(self.output / category / stage / "pytest"),
                    ],
                    env=environment,
                )
                self.tested = True
        finally:
            if not ran_pytest and environment.get(SPAWNER_TERMINAL) == "1":
                self.runtime.stream(
                    [
                        sys.executable,
                        "tests/live/spawner_flatten.py",
                        "--output",
                        str(self.output / category / stage / "flatten"),
                    ],
                    env=environment,
                )

    def release(self, name, owned):
        self.runtime.stream(
            [sys.executable, "tests/live/prepare_tickgen.py", "--cleanup", "--name", name],
            env=self.environment,
        )
        owned.remove(name)

    def cleanup(self, owned):
        deadline = self.runtime.deadline
        self.runtime.deadline = float("inf")
        failures = []
        try:
            try:
                for name in self.runtime.containers.copy():
                    try:
                        try:
                            self.runtime.stop(name)
                        finally:
                            save_logs(self.runtime, name, self.output / "containers")
                        self.runtime.command("podman", "rm", "-f", "-v", name)
                        self.runtime.containers.remove(name)
                    except (OSError, RuntimeError, subprocess.SubprocessError) as failure:
                        failures.append(f"{name}: {type(failure).__name__}")
                if failures:
                    raise RuntimeError(
                        "functional container cleanup failed: " + "; ".join(failures)
                    )
            finally:
                for name in owned.copy():
                    self.release(name, owned)
        finally:
            self.runtime.deadline = deadline


def certify_category(job, category):
    port = None
    owned = []
    try:
        if category in (Category.LOGIN, Category.HUB_READS, Category.HISTORY_ACCEPTANCE):
            name, port = job.main(category)
            job.environment["MT5_MAIN_PORT"] = str(port)
            job.flatten(port)
            job.permissions(name)
            if category is Category.LOGIN:
                job.round_trip(port)
                job.pytest(
                    category,
                    "logging",
                    ("tests/functional/test_terminal_logging.py",),
                    job.environment,
                )
            elif category is Category.HUB_READS:
                job.prime(port)
                environment = job.live_and_capped(category, name, port, owned)
                job.pytest(category, "live", ("tests/live",), environment)
            else:
                job.prime(port)
                for shortened in (True, False):
                    candidate, environment = job.candidate(
                        category, name, owned, shortened=shortened
                    )
                    if shortened:
                        stage = "shortened"
                        paths = ("tests/live/test_tickgen_shortened_cache.py",)
                    else:
                        stage = "full"
                        paths = ("tests/live/test_tickgen_history.py",)
                    job.pytest(category, stage, paths, environment)
                    job.release(candidate, owned)
        elif category is Category.HISTORY_GAP:
            port, environment = job.gap(category, owned)
            job.pytest(category, "gap", ("tests/live/test_tickgen_history.py",), environment)
        else:
            job.pytest(
                category, "live", ("tests/live",), {**job.environment, SPAWNER_TERMINAL: "1"}
            )
    finally:
        try:
            if port is not None:
                job.flatten(port)
        finally:
            job.cleanup(owned)


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


def report_failure(failure, redact):
    if failure.__context__ is not None:
        report_failure(failure.__context__, redact)
    print(
        redact(f"Functional certification failed: {type(failure).__name__}: {failure}"), flush=True
    )


def run(values, runtime, pytest_args=(), categories=tuple(Category)):
    if shutil.which("podman") is None:
        raise RuntimeError("Podman is not available")
    stem = f"mt5-functional-{uuid.uuid4().hex[:12]}"
    output = ROOT / "scripts" / stem
    output.mkdir(parents=True)
    runtime.deadline = work_deadline(os.environ.get("MT5_FUNCTIONAL_JOB_STARTED_AT"))
    reference = history.materialize(output / "exports")
    if reference["symbol"] != values["MT5_LIVE_HUB_SYMBOL"]:
        raise ValueError("the historical references name a different symbol")
    image = f"localhost/mt5-functional:{stem}"
    environment = {
        **os.environ,
        **values,
        "PYTHONPATH": os.pathsep.join(
            (
                str(ROOT),
                str(ROOT / "packages/client"),
                str(ROOT / "packages/server"),
                os.environ.get("PYTHONPATH", ""),
            )
        ),
        "MT5_FUNCTIONAL": "1",
        "MT5_FUNCTIONAL_EVIDENCE": str(output / "containers"),
        "MT5_FUNCTIONAL_DEADLINE": str(runtime.deadline),
        "MT5_IMAGE_TEST": image,
        "MT5_TICK_EXPORT_DIR": str(output / "exports"),
        "PYTEST_PLUGINS": ",".join(
            filter(None, (os.environ.get("PYTEST_PLUGINS"), "functional.pytest_gate"))
        ),
    }
    cache = Path.home() / ".cache" / "mt5-connector"
    cache.mkdir(parents=True, exist_ok=True)
    built = False
    with (
        (cache / "functional.lock").open("w") as lock,
        tempfile.TemporaryDirectory(prefix="mt5-functional-") as private,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        env_file = Path(private) / ".env"
        write(env_file, values)
        environment["MT5_FUNCTIONAL_ENV_FILE"] = str(env_file)
        job = Job(values, runtime, image, stem, output, environment, env_file, pytest_args)
        try:
            runtime.stream(["podman", "build", "--format=docker", "-t", image, str(ROOT)])
            built = True
            for category in categories:
                certify_category(job, category)
                runtime.deadline = work_deadline()
                environment["MT5_FUNCTIONAL_DEADLINE"] = str(runtime.deadline)
            if not job.tested:
                raise RuntimeError(f"no functional tests selected by narrowing {pytest_args!r}")
        finally:
            try:
                if built:
                    runtime.command("podman", "image", "rm", image)
            finally:
                runtime.redact.directory(output)
    print("Functional certification passed.", flush=True)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "logs":
        parser = argparse.ArgumentParser()
        parser.add_argument("directory", type=Path)
        parser.add_argument("--env-file", type=Path, required=True)
        arguments = parser.parse_args(sys.argv[2:])
        runtime = Runtime(Redactor(load(arguments.env_file)))
        failures = []
        for name in runtime.command("podman", "ps", "-a", "--format", "{{.Names}}").split():
            try:
                save_logs(runtime, name, arguments.directory / "containers")
            except (OSError, RuntimeError, subprocess.SubprocessError) as failure:
                failures.append(f"{name}: {type(failure).__name__}")
        if failures:
            raise RuntimeError("; ".join(failures))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "categories":
        parser = argparse.ArgumentParser()
        parser.add_argument("--json", action="store_true")
        parser.add_argument("--select", default="")
        arguments = parser.parse_args(sys.argv[2:])
        declared = declared_categories()
        selected = {
            Category(value.strip()) for value in arguments.select.split(",") if value.strip()
        }
        categories = [category for category in declared if not selected or category in selected]
        print(json.dumps(categories) if arguments.json else "\n".join(categories))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "redact":
        parser = argparse.ArgumentParser()
        parser.add_argument("directory", type=Path)
        parser.add_argument("--env-file", type=Path, default=Path(".env"))
        arguments = parser.parse_args(sys.argv[2:])
        Redactor(load(arguments.env_file)).directory(arguments.directory)
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Read the private demo connection settings. Default: .env.",
    )
    parser.add_argument(
        "--category",
        type=Category,
        choices=list(Category),
        action="append",
        help="Run the selected categories. Default: every category.",
    )
    parser.add_argument(
        "pytest_args",
        nargs=argparse.REMAINDER,
        help="Narrow tests within each category after --. Default: all tests.",
    )
    arguments = parser.parse_args()
    values = load(arguments.env_file)
    runtime = Runtime(Redactor(values))
    try:
        run(
            values,
            runtime,
            tuple(argument for argument in arguments.pytest_args if argument != "--"),
            tuple(
                category
                for category in Category
                if arguments.category is None or category in arguments.category
            ),
        )
    except Exception as failure:
        report_failure(failure, runtime.redact)
        raise SystemExit(1) from None


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        main()
    except Exception as failure:
        report_failure(failure, str)
        raise SystemExit(1) from None
