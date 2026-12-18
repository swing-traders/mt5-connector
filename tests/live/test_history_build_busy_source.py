"""Reject source drift before compiling the native busy-build probe."""

import pytest
from test_history_build_busy import ROOT, instrument

pytestmark = pytest.mark.unit

SOURCE = """void SendBusy(
#property script_show_inputs
input int size;
ArraySize(rows)
ArraySize(g_history)
ArraySize(g_queued)
ArraySize(g_outcomeRings)
ArraySize(g_floorSeries)
bool ReadM1(
bool SettleTicks(
"""


def test_probe_instruments_its_current_native_input():
    instrument((ROOT / "packages/server/mt5connector/server/mql5/Expert/ticks.mq5").read_text())


@pytest.mark.parametrize(
    "anchor",
    [
        "void SendBusy(",
        "#property script_show_inputs",
        "\ninput ",
        "ArraySize(",
        "ArraySize(g_history)",
        "ArraySize(g_queued)",
        "ArraySize(g_outcomeRings)",
        "bool ReadM1(",
        "bool SettleTicks(",
    ],
)
def test_a_missing_probe_edit_fails_at_instrumentation(anchor):
    broken = SOURCE.replace(anchor, "reformatted")
    with pytest.raises(AssertionError, match="matched no source"):
        instrument(broken)


@pytest.mark.parametrize(
    "anchor",
    ["void SendBusy(", "#property script_show_inputs", "bool ReadM1(", "bool SettleTicks("],
)
def test_an_ambiguous_unique_probe_edit_fails_at_instrumentation(anchor):
    with pytest.raises(AssertionError, match="matched 2 times"):
        instrument(SOURCE + anchor)


def test_probe_edits_exempt_only_the_three_object_pointer_arrays():
    assert instrument(SOURCE) == """void UnusedSendBusy(

int size;
BuildSize(rows)
ArraySize(g_history)
ArraySize(g_queued)
ArraySize(g_outcomeRings)
BuildSize(g_floorSeries)
bool UnusedReadM1(
bool UnusedSettleTicks(
"""
