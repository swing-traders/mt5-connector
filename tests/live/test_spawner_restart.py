"""The hub's restart with a history read in flight, collected last by its name: it kills the
shared spawner terminal, and its read is of the pair the history module downloaded first."""

import pytest
from test_hub_certification import (
    restart_loses_an_inflight_read_refuses_outage_and_replays_subscriptions as restart_case,
)
from test_spawner_live import scenario as scenario

from functional.categories import Category

pytestmark = pytest.mark.category(Category.COLD_HISTORY, order=4)


async def test_restart_with_a_history_read_in_flight(scenario, tmp_path):
    session, owner, control, _ = scenario
    await restart_case((session, owner), control, tmp_path)
