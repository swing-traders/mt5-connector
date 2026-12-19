"""Executes the EA's history bodies with deterministic terminal doubles.

Only MQL array declarations and pointer-member syntax are adapted to C++. The image compile
checks MQL syntax; these fixtures exercise admission, loading and generation without a terminal.
"""

import re
import subprocess
from enum import IntEnum, StrEnum
from pathlib import Path
from typing import TypedDict

import pytest

from tests.live import tickgen_oracle

ROOT = Path(__file__).resolve().parents[2]
EA = ROOT / "packages/server/mt5connector/server/mql5/Expert/ticks.mq5"

type NativeBar = tuple[int, float, float, float, float, int, int, int]
type NativeTick = tuple[int, float, float, float, int, int, int, float]


class ReadKind(IntEnum):
    BARS = 0
    TICKS = 1
    RANGES = 2


class Outcome(StrEnum):
    OK = "ok"
    SYNCING = "syncing"
    FAILED = "ea_error"


class HistoryCase(TypedDict, total=False):
    kind: ReadKind
    start: int
    end: int
    present: int
    period: int
    flags: int
    maxbars: int
    rates_error: int
    ticks_error: int
    error_through: int
    local_first: int
    history_start: int
    timeframe: int
    capacity_first: int
    position_error: int
    position_empty_success: bool
    rates_empty_success: bool
    first_date_available: bool
    rates_failures: int
    bars: list[NativeBar]
    ticks: list[NativeTick]


class HistoryResult(TypedDict):
    state: Outcome
    error: int
    boundary: int
    bars: list[int]
    ticks: list[NativeTick]
    generated: list[int]
    floors: list[tuple[int, int]]
    range_reads: list[tuple[int, int]]
    position_reads: list[tuple[int, int]]
    position_busies: list[int]


def bar(opened: int = 60, *, volume: int = 3) -> NativeBar:
    return (opened, 10, 12, 9, 11, volume, 2, 0)


def tick(stamp: int, bid: float, *, flags: int = 6) -> NativeTick:
    return (stamp // 1000, bid, tickgen_oracle.ask(bid, 2, 0.01, 2), 0, 0, stamp, flags, 0)


NS = 1_000_000_000


MAIN = """
int main() {
    int kind, bar_count, tick_count;
    HistoryRequest request(1, HUB_CALL_COPY_RATES_RANGE);
    std::cin >> kind >> request.from >> request.to >> request.present >> request.period
             >> request.flags >> maxbars >> rates_error >> ticks_error >> error_through
             >> local_first >> history_start >> request.timeframe >> capacity_first
             >> position_error >> position_empty_success >> rates_failures
             >> rates_empty_success >> first_date_available
             >> bar_count >> tick_count;
    HUB_SERIES = {request.timeframe};
    request.symbol = "fixture";
    for (int i = 0; i < bar_count; ++i) {
        MqlRates row;
        std::cin >> row.time >> row.open >> row.high >> row.low >> row.close
                 >> row.tick_volume >> row.spread >> row.real_volume;
        native_bars.push_back(row);
    }
    for (int i = 0; i < tick_count; ++i) {
        MqlTick row;
        std::cin >> row.time >> row.bid >> row.ask >> row.last >> row.volume
                 >> row.time_msc >> row.flags >> row.volume_real;
        native_ticks.push_back(row);
    }
    if (!std::cin) return 2;
    HistoryRun run;
    switch (kind) {
    case 0: RunBars(&request, run); break;
    case 1: RunTicks(&request, run); break;
    case 2: RunRanges(&request, run); break;
    default: return 2;
    }
    std::cout.precision(17);
    switch (run.state) {
    case RUN_GOING: std::cout << "ok"; break;
    case RUN_UNPROVEN: std::cout << "syncing"; break;
    case RUN_FAILED: std::cout << "ea_error"; break;
    }
    std::cout << ' ' << run.error << ' ' << request.servedThrough << '\\n';
    for (const auto& bar : request.rates) std::cout << bar.time << ' ';
    std::cout << '\\n';
    for (const auto& tick : request.ticks)
        std::cout << tick.time << ' ' << tick.bid << ' ' << tick.ask << ' ' << tick.last << ' '
                  << tick.volume << ' ' << tick.time_msc << ' ' << tick.flags << ' '
                  << tick.volume_real << '\\n';
    std::cout << \"FLAGS\\n\";
    for (auto minute : request.generatedMinutes) std::cout << minute << ' ';
    std::cout << \"\\nFLOORS\\n\";
    for (int i = 0; i < ArraySize(request.rangeFloors); ++i)
        std::cout << request.rangeTimeframes[i] << ' ' << request.rangeFloors[i] << '\\n';
    std::cout << "READS\\n";
    for (const auto& bounds : range_reads)
        std::cout << bounds.first << ' ' << bounds.second << '\\n';
    std::cout << "POSITIONS\\n";
    for (const auto& bounds : position_reads)
        std::cout << bounds.first << ' ' << bounds.second << '\\n';
    std::cout << "BUSIES\\n";
    for (int bound : position_busies) std::cout << bound << '\\n';
}
"""


def _cpp(source: str) -> str:
    source = re.sub(r"const (\w+) &(\w+)\[\]", r"const Array<\1> &\2", source)
    source = re.sub(r"(\w+) &(\w+)\[\]", r"Array<\1> &\2", source)
    source = re.sub(r"(\w+) (\w+)\[\];", r"Array<\1> \2;", source)
    return re.sub(r"\br\.", "r->", source)


def compile_history(directory: Path, mutation: tuple[str, str] | None = None) -> Path:
    source = EA.read_text()
    if mutation is not None:
        before, after = mutation
        if source.count(before) != 1:
            raise ValueError("native mutation must replace exactly one production expression")
        source = source.replace(before, after)
    declarations = source[
        source.index("#define MINUTE_SECONDS") : source.index("HistoryRequest *g_history")
    ]
    run = source[source.index("class HistoryRun") : source.index("bool IsBars")]
    bodies = source[source.index("void KeepRatesWithin") : source.index("// ── A request's run")]
    bodies = _cpp(bodies)
    prototypes = re.findall(
        r"^((?:bool|void|int|long|double|string) \w+\([^{}]*?\))\n\{", bodies, re.M
    )
    translation = '#include "native_history.hpp"\n'
    translation += _cpp(declarations + run)
    translation += "\n".join(signature + ";" for signature in prototypes) + "\n" + bodies + MAIN
    path = directory / "history.cpp"
    path.write_text(translation)
    executable = directory / "history"
    subprocess.run(
        [
            "c++",
            "-std=c++17",
            "-O0",
            "-I",
            str(Path(__file__).parent),
            str(path),
            "-o",
            str(executable),
        ],
        check=True,
        text=True,
        timeout=60,
    )
    return executable


@pytest.fixture(scope="session")
def native_history(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return compile_history(tmp_path_factory.mktemp("native-history"))


def run_history(executable: Path, request: HistoryCase) -> HistoryResult:
    bars = request.get("bars", [])
    ticks = request.get("ticks", [])
    fields = [
        ReadKind(request.get("kind", ReadKind.TICKS)),
        request.get("start", 60_000_000_000),
        request.get("end", 119_999_999_999),
        request.get("present", 180),
        request.get("period", 60),
        request.get("flags", 0xFFFFFFFF),
        request.get("maxbars", 100000),
        request.get("rates_error", 0),
        request.get("ticks_error", 0),
        request.get("error_through", 0),
        request.get("local_first", 0),
        request.get("history_start", 60),
        request.get("timeframe", 1),
        request.get("capacity_first", 0),
        request.get("position_error", request.get("rates_error", 0)),
        int(request.get("position_empty_success", False)),
        request.get("rates_failures", 0),
        int(request.get("rates_empty_success", False)),
        int(request.get("first_date_available", True)),
        len(bars),
        len(ticks),
    ]
    text = "\n".join(" ".join(map(str, row)) for row in [fields, *bars, *ticks])
    result = subprocess.run(
        [str(executable)], input=text, text=True, capture_output=True, check=True, timeout=10
    )
    rows, flags = result.stdout.split("FLAGS\n")
    minutes, floors = flags.split("FLOORS\n")
    floors, reads = floors.split("READS\n")
    reads, positions = reads.split("POSITIONS\n")
    positions, busies = positions.split("BUSIES\n")
    state, opens, *ticks = rows.splitlines()
    status, error, boundary = state.split()
    decoded_ticks = []
    for row in ticks:
        t, bid, ask, last, volume, msc, tick_flags, volume_real = row.split()
        decoded_ticks.append(
            (
                int(t),
                float(bid),
                float(ask),
                float(last),
                int(volume),
                int(msc),
                int(tick_flags),
                float(volume_real),
            )
        )
    decoded_floors = []
    for row in floors.splitlines():
        timeframe, floor = map(int, row.split())
        decoded_floors.append((timeframe, floor))
    return {
        "state": Outcome(status),
        "error": int(error),
        "boundary": int(boundary),
        "bars": list(map(int, opens.split())),
        "ticks": decoded_ticks,
        "generated": list(map(int, minutes.split())),
        "floors": decoded_floors,
        "range_reads": [tuple(map(int, row.split())) for row in reads.splitlines()],
        "position_reads": [tuple(map(int, row.split())) for row in positions.splitlines()],
        "position_busies": list(map(int, busies.split())),
    }
