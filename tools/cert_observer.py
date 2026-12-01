"""Private preconditions and evidence capture; observed calls retain their original behavior."""

import functools
import hashlib
import json
import os
import time
from dataclasses import asdict
from pathlib import Path

import certification
import pytest

from mt5connector.client.hub import HubSession

state = None
root = Path(os.environ["RERUN_EVIDENCE"])


def observe(cls, name, record):
    original = getattr(cls, name)

    @functools.wraps(original)
    async def wrapped(self, *args, **kwargs):
        began = time.monotonic()
        result = await original(self, *args, **kwargs)
        if state is not None:
            record(state, began, time.monotonic(), args, kwargs, result)
        return result

    setattr(cls, name, wrapped)


def stream_record(kind):
    def record(target, began, ended, args, kwargs, result):
        target["streams"].append(
            {
                "operation": kind,
                "began": began,
                "acknowledged": ended,
                "stream": args[0].stream.value,
                "symbol": args[0].symbol,
            }
        )

    return record


def pytest_configure(config):
    original_run = certification.Throwaway.run

    async def run(self, *args, **kwargs):
        if args == ("kill", "--signal", "KILL", self.container):
            # Restart restores AppData, including Common Files, from the baked image.
            contents = await original_run(
                self,
                "exec",
                self.container,
                "python3",
                "-c",
                "import pathlib,sys;print(pathlib.Path(sys.argv[1]).read_text())",
                self.probe_file,
            )
            (root / "probe-before-restart.tsv").write_text(contents)
        return await original_run(self, *args, **kwargs)

    certification.Throwaway.run = run
    if root.name.startswith("ro-"):
        import test_hub_certification

        original_backlog = test_hub_certification.close_backlog
        original_journal = test_hub_certification.journal_after

        def backlog(*args, **kwargs):
            result = original_backlog(*args, **kwargs)
            if state is not None and kwargs.get("acknowledged_at") is not None:
                state.setdefault("acknowledged_backlogs", []).append(
                    {
                        "acknowledged_at": kwargs["acknowledged_at"],
                        "requested": sorted([[role.value, symbol] for role, symbol in result[0]]),
                        "waiting": sorted([[role.value, symbol] for role, symbol in result[1]]),
                    }
                )
            return result

        def journal(log, acknowledged_at):
            result = original_journal(log, acknowledged_at)
            if state is not None:
                state.setdefault("journal_boundaries", []).append(
                    {
                        "acknowledged_at": acknowledged_at,
                        "lines": result,
                    }
                )
            return result

        test_hub_certification.close_backlog = backlog
        test_hub_certification.journal_after = journal
    observe(
        certification.Throwaway,
        "history_snapshot",
        lambda target, began, ended, args, kwargs, value: target.setdefault(
            "history_snapshots", []
        ).append({"symbol": args[0], "began": began, "ended": ended, "snapshot": value}),
    )
    observe(
        certification,
        "health",
        lambda target, began, ended, args, kwargs, value: target.setdefault("health", []).append(
            {"began": began, "ended": ended, "value": value}
        ),
    )
    observe(
        certification.Throwaway,
        "logs",
        lambda target, began, ended, args, kwargs, value: target["logs"].append(
            {"since": args[0], "began": began, "ended": ended, "text": value}
        ),
    )
    observe(
        certification.Throwaway,
        "observations",
        lambda target, began, ended, args, kwargs, value: target.update(
            observations_at=ended, observations=value
        ),
    )
    observe(
        certification.Throwaway,
        "command",
        lambda target, began, ended, args, kwargs, value: target["commands"].append(
            {
                "operation": args[0].value,
                "symbol": args[1],
                "began": began,
                "ended": ended,
                "observation": asdict(value),
            }
        ),
    )
    observe(HubSession, "subscribe", stream_record("subscribe"))
    observe(HubSession, "unsubscribe", stream_record("unsubscribe"))


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item):
    global state
    if os.environ.get("RERUN_DEMO") == "1":
        from cert_gate import wait_demo_gate

        wait_demo_gate(root)
    state = {
        "nodeid": item.nodeid,
        "started_unix_s": time.time(),
        "started_monotonic": time.monotonic(),
        "logs": [],
        "streams": [],
        "commands": [],
    }


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    if report.when == "call" and state is not None:
        state.update(
            finished_unix_s=time.time(),
            finished_monotonic=time.monotonic(),
            outcome=report.outcome,
            seconds=report.duration,
            stdout=report.capstdout,
            stderr=report.capstderr,
            longrepr=str(report.longrepr) if report.failed else "",
        )
        directory = root / "case-evidence"
        directory.mkdir(exist_ok=True)
        name = hashlib.sha256(item.nodeid.encode()).hexdigest()[:16]
        saved = dict(state)
        if "observations" in saved:
            saved["observations"] = [asdict(row) for row in saved["observations"]]
        (directory / (name + ".json")).write_text(json.dumps(saved, default=str))
        with (root / "case-index.jsonl").open("a") as file:
            file.write(
                json.dumps(
                    {
                        "nodeid": item.nodeid,
                        "file": name + ".json",
                        "outcome": report.outcome,
                        "seconds": report.duration,
                    }
                )
                + "\n"
            )
