"""The image's health probe: passes when the hub's /health answers HTTP 200 and the terminal reports
itself connected to its trade server, printing the terminal's last ping as `ping_ms=<value>`;
otherwise prints what failed and exits 1."""

from __future__ import annotations

import os
import sys
import time
import urllib.error
import urllib.request
from decimal import Decimal
from http import HTTPStatus

from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

from mt5connector.server.wire import binary, calls

# Within the image's healthcheck timeout, the interpreter's start beside it: both asks, the
# connection's close included.
_BOUND_S = 3.5
_REQUEST_ID = 1


def _remaining(deadline: float) -> float:
    return max(0.0, deadline - time.monotonic())


def _health_refusal(port: int, deadline: float) -> str | None:
    """Why the hub's /health does not answer 200, None when it does."""
    url = f"http://127.0.0.1:{port}/health"
    try:
        with urllib.request.urlopen(url, timeout=_remaining(deadline)) as response:
            status = response.status
    except urllib.error.HTTPError as answered:
        status = answered.code
    except OSError as failure:
        return f"{url}: {failure}"
    if status == HTTPStatus.OK:
        return None
    else:
        return f"{url}: HTTP {status}"


def _terminal_info(port: int, deadline: float):
    """The terminal's `terminal_info()`, asked through the hub as a consumer; raises RuntimeError
    for an answer that carries an error."""
    row = calls.CALLS[calls.Call.TERMINAL_INFO]
    count, arguments = calls.encode_arguments(row, {})
    ws = connect(f"ws://127.0.0.1:{port}", open_timeout=_remaining(deadline))
    try:
        ws.send(binary.encode(binary.AdapterHello()))
        ws.send(binary.encode(binary.Request(_REQUEST_ID, row.call, count, arguments)))
        parts = []
        while True:
            frame = binary.decode(ws.recv(timeout=_remaining(deadline)), binary.Sender.HUB)
            if isinstance(frame, binary.Answer) and frame.error is not None:
                raise RuntimeError(f"{frame.error.kind.name.lower()}: {frame.error.message}")
            elif isinstance(frame, binary.Answer):
                parts.append(calls.read_hub_result(row, frame))
                if frame.last:
                    return calls.typed(row, calls.joined(row, parts))
            elif not isinstance(frame, binary.Busy):
                raise RuntimeError(f"an unexpected {type(frame).__name__} frame")
    finally:
        # The close waits its close_timeout for the hub's reply, then drops the connection.
        ws.close_timeout = _remaining(deadline)
        ws.close()


def main() -> int:
    port = int(os.environ["MT5_HUB_PORT"])
    deadline = time.monotonic() + _BOUND_S
    refusal = _health_refusal(port, deadline)
    if refusal is not None:
        print(refusal)
        return 1
    try:
        terminal = _terminal_info(port, deadline)
    except (OSError, TimeoutError, WebSocketException, binary.CodecError, RuntimeError) as failure:
        print(f"terminal_info: {failure}")
        return 1
    if terminal.connected:
        # TERMINAL_PING_LAST is in microseconds.
        print(f"ping_ms={Decimal(terminal.ping_last).scaleb(-3)}")
        return 0
    else:
        print("terminal_info: the terminal is not connected to its trade server")
        return 1


if __name__ == "__main__":
    sys.exit(main())
