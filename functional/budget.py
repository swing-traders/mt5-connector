"""The workflow's work lifetime, pytest teardown and post-pytest cleanup allowances."""

import math
import re
import time

from . import ROOT
from .certify import SETTLE_SECONDS

_ea = (ROOT / "packages/server/mt5connector/server/mql5/Expert/ticks.mq5").read_text()
(_busy_margin,) = re.findall(r"^#define BUSY_MARGIN_S (\d+)$", _ea, re.MULTILINE)
EA_BUSY_MARGIN_S = int(_busy_margin)
TEARDOWN_RESERVE_S = SETTLE_SECONDS + EA_BUSY_MARGIN_S
# Run 48690624023, chart-lifecycle job 149742356993, lines 4816-4926:
# pytest summary 04:56:35.8893736Z to last job-log line 04:56:58.9390902Z on 2026-12-11.
LONGEST_POST_PYTEST_S = 23.0497166
POST_PYTEST_RESERVE_S = math.ceil(LONGEST_POST_PYTEST_S + EA_BUSY_MARGIN_S)


def category_seconds():
    workflow = (ROOT / ".github/workflows/functional.yml").read_text()
    section = workflow.split("\n  certify:\n", 1)[1].split("\n  result:\n", 1)[0]
    (minutes,) = re.findall(r"^    timeout-minutes: (\d+)$", section, re.MULTILINE)
    return int(minutes) * 60 - TEARDOWN_RESERVE_S - POST_PYTEST_RESERVE_S


def work_deadline(started_at=None):
    now = time.time()
    started = now if started_at is None else float(started_at)
    return time.monotonic() + started + category_seconds() - now
