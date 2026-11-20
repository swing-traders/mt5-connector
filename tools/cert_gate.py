import json
import os
import subprocess
import time
from enum import StrEnum
from pathlib import Path


class RunStatus(StrEnum):
    COMPLETED = "completed"
    IN_PROGRESS = "in_progress"
    QUEUED = "queued"
    REQUESTED = "requested"
    WAITING = "waiting"
    PENDING = "pending"


def wait_demo_gate(evidence):
    root = Path(evidence)
    while True:
        latest = subprocess.run(
            [
                "gh",
                "run",
                "list",
                "--repo",
                os.environ["CERT_FUNCTIONAL_REPO"],
                "--workflow",
                "functional",
                "--limit",
                "5",
                "--json",
                "databaseId,status,conclusion",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        active = subprocess.run(
            [
                "gh",
                "run",
                "list",
                "--repo",
                "swing-traders/nautilus-trader",
                "--workflow",
                "functional",
                "--status",
                RunStatus.IN_PROGRESS,
                "--limit",
                "100",
                "--json",
                "databaseId,status",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        rows = json.loads(latest.stdout)
        running = json.loads(active.stdout)
        clear = not running and all(RunStatus(row["status"]) is RunStatus.COMPLETED for row in rows)
        with (root / "functional-gate-history.jsonl").open("a") as file:
            file.write(
                json.dumps(
                    {
                        "unix_s": time.time(),
                        "latest": rows,
                        "active": running,
                        "clear": clear,
                    }
                )
                + "\n"
            )
        if clear:
            print("FUNCTIONAL_GATE_CLEAR", flush=True)
            return
        print("FUNCTIONAL_GATE_BUSY_NO_ORDERS", flush=True)
        time.sleep(60)
