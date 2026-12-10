"""Execute the collector's native window selection with recorded terminal answers."""

import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit


def stamp(value):
    return int(datetime.fromisoformat(value).replace(tzinfo=UTC).timestamp())


@pytest.fixture(scope="module")
def collector(tmp_path_factory):
    directory = tmp_path_factory.mktemp("native-window")
    source = (Path(__file__).with_name("tickgen_raw.mq5")).read_text()
    selection = source.split("bool NativeWindow(", 1)[1].split("\nstring Exact(", 1)[0]
    selection = (
        ("bool NativeWindow(" + selection)
        .replace("MqlTick first[];", "std::vector<MqlTick> first;")
        .replace("MqlRates bars[];", "std::vector<MqlRates> bars;")
    )
    harness = directory / "collector.cpp"
    harness.write_text(
        """
#include <iostream>
#include <string>
#include <vector>
using string = std::string;
using ulong = unsigned long;
struct MqlTick { long time; };
struct MqlRates { long time; long tick_volume; };
long first_tick, read_from, read_to;
std::vector<MqlRates> held;
const int COPY_TICKS_ALL = 0;
ulong GetTickCount64() { return 0; }
bool IsStopped() { return false; }
void ResetLastError() {}
int GetLastError() { return 0; }
void Sleep(int) {}
int CopyTicks(string, std::vector<MqlTick>& ticks, int, int, int) {
    ticks.push_back({first_tick});
    return 1;
}
bool ReadBars(string, long from, long to, std::vector<MqlRates>& bars) {
    read_from = from;
    read_to = to;
    for (auto bar : held)
        if (from <= bar.time && bar.time <= to) bars.push_back(bar);
    return true;
}
int ArraySize(const std::vector<MqlRates>& bars) { return bars.size(); }
template<typename... Args> string StringFormat(string, Args...) { return ""; }
#define READ_BOUND_S 1800
"""
        + selection
        + """
int main(int argc, char** argv) {
    first_tick = std::stol(argv[1]);
    long latest = std::stol(argv[2]), from = 0, to = 0;
    for (int i = 4; i < argc; i += 2)
        held.push_back({std::stol(argv[i]), std::stol(argv[i + 1])});
    string summary;
    bool ok = NativeWindow("EURUSD.a", argv[3], latest, from, to, summary);
    std::cout << ok << " " << from << " " << to << " " << read_from << " " << read_to;
}
"""
    )
    executable = directory / "collector"
    subprocess.run(
        ["g++", "-std=c++17", "-Wall", "-Werror", str(harness), "-o", str(executable)],
        capture_output=True,
        text=True,
        check=True,
    )
    return executable


def select(collector, label, first, latest, bars=()):
    result = subprocess.run(
        [
            str(collector),
            str(stamp(first)),
            str(stamp(latest)),
            label,
            *[str(value) for time, volume in bars for value in (stamp(time), volume)],
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return tuple(map(int, result.stdout.split()))


def test_five_days_end_exactly_fifteen_minutes_before_the_latest_tick(collector):
    assert select(collector, "five-days", "2026-11-20T00:00:00", "2026-11-30T10:00:37")[:3] == (
        1,
        stamp("2026-11-25T09:45:37"),
        stamp("2026-11-30T09:45:36"),
    )


def test_monday_before_1424_selects_fridays_traded_bar(collector):
    assert select(
        collector,
        "minute-1424",
        "2026-11-20T00:00:00",
        "2026-11-30T10:00:00",
        [
            ("2026-11-26T14:24:00", 20),
            ("2026-11-27T14:24:00", 30),
            ("2026-11-28T14:24:00", 0),
            ("2026-11-29T14:24:00", 0),
            ("2026-11-30T09:44:00", 40),
            ("2026-11-30T14:24:00", 50),
        ],
    ) == (
        1,
        stamp("2026-11-27T14:24:00"),
        stamp("2026-11-27T14:24:59"),
        stamp("2026-11-25T09:45:00"),
        stamp("2026-11-30T09:44:59"),
    )


def test_the_latest_1424_before_the_cutoff_wins(collector):
    assert select(
        collector,
        "minute-1424",
        "2026-11-20T00:00:00",
        "2026-12-01T15:00:00",
        [("2026-11-30T14:24:00", 20), ("2026-12-01T14:24:00", 30)],
    )[:3] == (1, stamp("2026-12-01T14:24:00"), stamp("2026-12-01T14:24:59"))


@pytest.mark.parametrize("label", ["five-days", "minute-1424"])
def test_under_five_days_of_complete_native_history_fails(collector, label):
    assert select(collector, label, "2026-11-25T09:45:00", "2026-11-30T10:00:00")[0] == 0


def test_no_traded_1424_fails(collector):
    assert (
        select(
            collector,
            "minute-1424",
            "2026-11-20T00:00:00",
            "2026-11-30T10:00:00",
            [("2026-11-27T14:24:00", 0)],
        )[0]
        == 0
    )
