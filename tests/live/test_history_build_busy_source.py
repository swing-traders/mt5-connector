"""Reject source drift before compiling the native busy-build probe."""

import pytest
from test_history_build_busy import instrument

pytestmark = pytest.mark.unit

SOURCE = """void SendBusy(
#property script_show_inputs
input int size;
ArraySize(rows)
ArraySize(g_history)
ArraySize(g_queued)
ArraySize(g_outcomeRings)
ArraySize(g_floorSeries)
k < na + nb;
"""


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
        "k < na + nb;",
    ],
)
def test_a_missing_probe_edit_fails_at_instrumentation(anchor):
    broken = SOURCE.replace(anchor, "reformatted")
    with pytest.raises(AssertionError, match="matched no source"):
        instrument(broken)


@pytest.mark.parametrize(
    "anchor", ["void SendBusy(", "#property script_show_inputs", "k < na + nb;"]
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
k < na + nb && BuildStep();
"""
