"""Build the checkout and certify its image on the configured demo login."""

import argparse
import asyncio
import fcntl
import json
import os
import shutil
import signal
import sys
import tempfile
import uuid
from pathlib import Path

from . import ROOT, history
from .certify import CALL_SECONDS, certify
from .runtime import Runtime
from .session import connected
from .settings import Redactor, load, write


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

    print(f"Connecting for {symbol} history synchronization.", flush=True)
    session = await connected(runtime, port)
    print(f"Requesting settled {symbol} history ranges.", flush=True)
    try:
        await asyncio.wait_for(session.deferring(calls.Call.RANGES, symbol=symbol), 4 * 3600)
    finally:
        await session.disconnect()


async def confirm_flat(runtime, port):
    from mt5connector.wire import calls

    session = await connected(runtime, port)
    try:
        positions = (
            await asyncio.wait_for(session.deferring(calls.Call.POSITIONS_GET), CALL_SECONDS)
        ).result
        orders = (
            await asyncio.wait_for(session.deferring(calls.Call.ORDERS_GET), CALL_SECONDS)
        ).result
        if positions or orders:
            raise RuntimeError("the login is not flat after the functional suites")
    finally:
        await session.disconnect()
    print("Final login state: flat, no orders.", flush=True)


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


def run(values, runtime, pytest_args=()):
    if shutil.which("podman") is None:
        raise RuntimeError("Podman is not available")
    stem = f"mt5-functional-{uuid.uuid4().hex[:12]}"
    output = ROOT / "scripts" / stem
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
        "MT5_IMAGE_TEST": image,
        "MT5_TICK_EXPORT_DIR": str(output / "exports"),
        "PYTEST_PLUGINS": ",".join(
            filter(None, (os.environ.get("PYTEST_PLUGINS"), "functional.pytest_gate"))
        ),
    }
    cache = Path.home() / ".cache" / "mt5-connector"
    cache.mkdir(parents=True, exist_ok=True)
    owned_history = []
    owned_live = None
    built = False
    with (
        (cache / "functional.lock").open("w") as lock,
        tempfile.TemporaryDirectory(prefix="mt5-functional-") as private,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        env_file = Path(private) / ".env"
        write(env_file, values)
        environment["MT5_FUNCTIONAL_ENV_FILE"] = str(env_file)
        try:
            runtime.stream(["podman", "build", "--format=docker", "-t", image, str(ROOT)])
            built = True
            main_name = f"{stem}-main"
            port = runtime.boot(image, main_name, env_file, volume="mt5-functional-main-bases")
            runtime.authorized(main_name, values["MT5_SERVER"])
            runtime.healthy(main_name, port)
            runtime.permissions(main_name)
            asyncio.run(round_trip(runtime, port, values))
            runtime.stream(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    "tests/functional/test_terminal_logging.py",
                    "-v",
                    "--tb=short",
                ],
                env=environment,
            )
            asyncio.run(prime(runtime, port, values["MT5_LIVE_HUB_SYMBOL"]))
            owned_live = f"{stem}-live"
            live_output = output / "live"
            runtime.stream(
                [
                    sys.executable,
                    "tests/live/prepare_live.py",
                    "--image",
                    image,
                    "--seed-container",
                    main_name,
                    "--name",
                    owned_live,
                    "--output",
                    str(live_output),
                ],
                env=environment,
            )
            recorded = json.loads((live_output / "provenance.json").read_text())
            capped_name = f"{stem}-capped"
            capped_port = runtime.boot(
                image,
                capped_name,
                env_file,
                maxbars=recorded["cap"]["requested"],
                volume=recorded["capped_volume"],
            )
            runtime.authorized(capped_name, values["MT5_SERVER"])
            runtime.healthy(capped_name, capped_port)
            runtime.permissions(capped_name)
            asyncio.run(prime(runtime, capped_port, values["MT5_LIVE_HUB_SYMBOL"]))
            environment["MT5_LIVE_HUB_URL"] = f"ws://127.0.0.1:{port}"
            environment["MT5_LIVE_CAPPED_HUB_URL"] = f"ws://127.0.0.1:{capped_port}"
            environment["MT5_LIVE_PREPARED_DIR"] = str(live_output)
            runtime.stream(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    *(
                        pytest_args
                        if any(argument.startswith("tests/") for argument in pytest_args)
                        else (
                            "tests/live/test_spawner_history.py",
                            "tests/live/test_spawner_open_order.py",
                            "tests/live/test_spawner_live.py",
                            "tests/live/test_hub_certification.py",
                            "tests/live/test_ea_scheduling.py",
                            "tests/live/test_execution_live.py",
                            "tests/live/test_account_pacing.py",
                            "tests/live/test_hub_live.py",
                            "tests/live/test_history_build_busy.py",
                            "tests/live/test_spawner_restart.py",
                            *pytest_args,
                        )
                    ),
                    "-v",
                    "--tb=short",
                ],
                env=environment,
            )
            history.run(runtime, image, main_name, stem, output, environment, owned_history)
            asyncio.run(confirm_flat(runtime, port))
        finally:
            try:
                for name in owned_history:
                    runtime.stream(
                        [
                            sys.executable,
                            "tests/live/prepare_tickgen.py",
                            "--cleanup",
                            "--name",
                            name,
                        ],
                        env=environment,
                    )
            finally:
                try:
                    runtime.cleanup()
                finally:
                    try:
                        if owned_live is not None:
                            runtime.stream(
                                [
                                    sys.executable,
                                    "tests/live/prepare_tickgen.py",
                                    "--cleanup",
                                    "--name",
                                    owned_live,
                                ],
                                env=environment,
                            )
                    finally:
                        if built:
                            runtime.command("podman", "image", "rm", image)
    print("Functional certification passed.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Read the private demo connection settings. Default: .env.",
    )
    parser.add_argument(
        "pytest_args",
        nargs=argparse.REMAINDER,
        help="Select live tests with pytest arguments after --. Default: all certification tests.",
    )
    arguments = parser.parse_args()
    values = load(arguments.env_file)
    runtime = Runtime(Redactor(values))
    try:
        run(
            values,
            runtime,
            tuple(argument for argument in arguments.pytest_args if argument != "--"),
        )
    except Exception as failure:
        print(
            runtime.redact(f"Functional certification failed: {type(failure).__name__}: {failure}"),
            flush=True,
        )
        raise SystemExit(1) from None


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        main()
    except Exception as failure:
        print(f"Functional certification failed: {type(failure).__name__}: {failure}", flush=True)
        raise SystemExit(1) from None
