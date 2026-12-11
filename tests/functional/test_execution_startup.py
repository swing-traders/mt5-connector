"""The burst uses the execution role started with the terminal."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

from functional.execution_burst import Burst


async def test_an_execution_role_already_serving_at_startup_is_ready_for_the_burst():
    runtime = SimpleNamespace(
        redact=str, logs=lambda name: "execution EA for STARTUP connected: endpoint\n"
    )
    burst = Burst(runtime, "terminal", 9000, {}, nodes=1, symbols=1, rounds=1)
    burst.control = SimpleNamespace(request=AsyncMock())
    await burst._open_execution_chart()
    burst.control.request.assert_not_awaited()
