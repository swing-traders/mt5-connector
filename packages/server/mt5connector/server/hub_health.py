"""The hub's liveness: the spawner, account and execution EAs connected, the server-time sample
fresh and the broker clock verified; its body carries the clock and the load either way."""

import dataclasses
from collections import Counter
from http import HTTPStatus

from mt5connector.server.hub_gate import ClockGate
from mt5connector.server.hub_requests import Pending
from mt5connector.server.wire.binary import ChartStatus


def health(
    gate: ClockGate,
    spawner: bool,
    account: bool,
    execution: bool,
    pending: list[Pending],
    labels: dict[object, tuple[str, str]],
    chart_status: ChartStatus | None,
) -> tuple[HTTPStatus, dict[str, object]]:
    """The status and the body of /health; `labels` names each EA by its chart's role and symbol."""
    age_s = gate.sample_age_s()
    by_ea = Counter(pending_request.ea for pending_request in pending)
    result = {
        "spawner": spawner,
        "account": account,
        "execution": execution,
        "chart_count": None if chart_status is None else chart_status.count,
        "chart_limit": chart_status is not None
        and (chart_status.count >= chart_status.capacity or chart_status.refused_at > 0),
        "chart_limit_refused_at": None if chart_status is None else chart_status.refused_at,
        "clock": None if gate.verification is None else dataclasses.asdict(gate.verification),
        "sample_age_s": None if age_s is None else round(age_s, 3),
        "bootstrap_missed": gate.bootstrap_missed,
        "in_flight": len(pending),
        "pending": [
            {"role": labels[ea][0], "symbol": labels[ea][1], "requests": count}
            for ea, count in by_ea.items()
        ],
    }
    if not spawner:
        error = "no spawner is connected"
    elif not account:
        error = "no account EA is connected"
    elif not execution:
        error = "no execution EA is connected"
    elif gate.verification is None:
        error = "the broker clock is not verified"
    elif not gate.is_fresh():
        error = "the latest server-time sample is not fresh"
    else:
        error = None
    if error is None:
        return HTTPStatus.OK, {"ok": True, "result": result}
    else:
        return HTTPStatus.SERVICE_UNAVAILABLE, {"ok": False, "error": error, "result": result}
