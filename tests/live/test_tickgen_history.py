"""The every-tick generator's historical acceptance against the candidate hub tests/live/
prepare_tickgen.py starts: the tester's exported weeks, a doji read alone, the venue's real ticks,
and a later tickless minute generated inside the tick era. MT5_TICK_EXPORT_DIR and MT5_TICK_RAW_DIR
name the tester lane's inputs; MT5_GAP_PREPARED_DIR names the installed custom-symbol input.
MT5_TICK_ACCEPTANCE_REQUIRED=1 fails a case whose inputs or hub are missing instead of skipping it.
"""

import asyncio
import csv
import hashlib
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import tickgen_capture
import tickgen_gap
import tickgen_oracle as oracle
from certification import with_chart_service
from tickgen_reference import REFERENCE

from functional.categories import Category
from mt5connector.client.config import MT5Config
from mt5connector.client.hub import HubSession
from mt5connector.wire import calls, mirror
from mt5connector.wire.broker_clock import BrokerClock

CHECKOUT = Path(__file__).resolve().parents[2]
SYMBOL = os.environ.get("MT5_LIVE_HUB_SYMBOL")
HUB_URL = os.environ.get("MT5_LIVE_HUB_URL", "ws://127.0.0.1:9000")
EXPORT_DIR = os.environ.get("MT5_TICK_EXPORT_DIR")
RAW_DIR = os.environ.get("MT5_TICK_RAW_DIR")
REQUIRED = os.environ.get("MT5_TICK_ACCEPTANCE_REQUIRED") == "1"
CLOCK = BrokerClock(ZoneInfo("America/New_York"), timedelta(hours=7))
EA_SOURCE = "packages/server/mt5connector/server/mql5/Expert/ticks.mq5"
NS = 1_000_000_000
MINUTE_S = 60
WEEK_S = 7 * 86_400
# How long one history read may stay deferred while the candidate's history EA reads.
SYNCED_S = 2 * calls.HISTORY_BUSY_S


@dataclass(frozen=True)
class Week:
    """A tester export's identity and the figures registered for it."""

    job: str
    sha256: dict[str, str]
    minutes: int
    full_volume: int
    deficit: int
    scaffolds: int
    within_one_point: int


WEEKS = tuple(Week(**week) for week in REFERENCE["weeks"])
WORKED_MINUTE = REFERENCE["worked_minute"]
WORKED_PATH = REFERENCE["worked_path"]


def unavailable(reason: str):
    if REQUIRED:
        pytest.fail(reason)
    else:
        pytest.skip(reason)


class Log:
    def debug(self, message: str) -> None:
        pass

    def info(self, message: str) -> None:
        pass

    def warning(self, message: str) -> None:
        print(message)

    def error(self, message: str) -> None:
        print(message)

    def exception(self, message: str, failure: BaseException) -> None:
        print(f"{message}: {failure!r}")


@dataclass
class Export:
    """A week's tester export: its M1 inputs and its ticks by raw broker minute, prices in
    points."""

    week: Week
    digits: int
    bars: list[tuple]
    ticks: dict[int, list[tuple]]


@dataclass
class Read:
    """What the candidate answered for a week."""

    bars: list[tuple]
    last_direction: int
    minutes: dict[int, list[tuple]]


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_export(directory: Path, week: Week) -> Export:
    out = directory / week.job / "out"
    for name, digest in week.sha256.items():
        if not (out / name).is_file():
            unavailable(f"{out / name} is missing")
        assert sha256(out / name) == digest, f"{out / name} is not the registered export"
    with open(out / "metadata.csv", newline="") as file:
        metadata = {row["key"]: row["value"] for row in csv.DictReader(file)}
    digits = int(metadata["digits"])
    with open(out / "bars.csv", newline="") as file:
        bars = [
            (
                int(row["time"]),
                tickgen_capture.points(float(row["open"]), digits),
                tickgen_capture.points(float(row["high"]), digits),
                tickgen_capture.points(float(row["low"]), digits),
                tickgen_capture.points(float(row["close"]), digits),
                int(row["tick_volume"]),
                int(row["spread"]),
            )
            for row in csv.DictReader(file)
        ]
    ticks: dict[int, list[tuple]] = {}
    with open(out / "ticks.csv", newline="") as file:
        for row in csv.DictReader(file):
            stamp = int(row["time_msc"])
            ticks.setdefault(stamp // 60_000 * MINUTE_S, []).append(
                (stamp, tickgen_capture.points(float(row["bid"]), digits))
            )
    return Export(week, digits, bars, ticks)


def bar_points(bar, digits: int) -> tuple:
    return (
        CLOCK.to_broker(int(bar["time"])),
        tickgen_capture.points(float(bar["open"]), digits),
        tickgen_capture.points(float(bar["high"]), digits),
        tickgen_capture.points(float(bar["low"]), digits),
        tickgen_capture.points(float(bar["close"]), digits),
        int(bar["tick_volume"]),
        int(bar["spread"]),
    )


def tick_row(tick) -> tuple:
    return (
        int(tick["time"]),
        int(tick["time_msc"]),
        float(tick["bid"]),
        float(tick["ask"]),
        float(tick["last"]),
        int(tick["volume"]),
        int(tick["flags"]),
        float(tick["volume_real"]),
    )


def by_minute(ticks) -> dict[int, list[tuple]]:
    """Each true-UTC minute's ticks, in answer order."""
    grouped: dict[int, list[tuple]] = {}
    for tick in ticks:
        row = tick_row(tick)
        grouped.setdefault(row[1] // 60_000 * MINUTE_S, []).append(row)
    return grouped


async def session_reads(reads):
    session = HubSession(
        MT5Config(account=1, server="unused", ws_url=HUB_URL),
        asyncio.get_running_loop(),
        lambda frame: None,
        None,
        Log(),
    )
    await session.connect()
    try:
        return await with_chart_service(HUB_URL, reads(session))
    finally:
        await session.disconnect()


async def m1(session: HubSession, start: int, end: int):
    answered = await asyncio.wait_for(
        session.deferring(
            calls.Call.COPY_RATES_RANGE,
            symbol=SYMBOL,
            timeframe=mirror.TIMEFRAME_M1,
            date_from=(start + MINUTE_S) * NS,
            date_to=(end + MINUTE_S) * NS,
        ),
        SYNCED_S,
    )
    return answered.result


async def every_tick(session: HubSession, start_ns: int, end_ns: int):
    answered = await asyncio.wait_for(
        session.deferring(
            calls.Call.COPY_TICKS_RANGE,
            symbol=SYMBOL,
            date_from=start_ns,
            date_to=end_ns,
            flags=mirror.COPY_TICKS_ALL,
        ),
        SYNCED_S,
    )
    return answered.result


def last_non_doji(bars: list[tuple]) -> int | None:
    for _t, o, _h, _l, c, _v, _s in reversed(bars):
        if c != o:
            return oracle.sign(c - o)
    return None


@pytest.fixture
def gap_provenance(monkeypatch):
    directory = os.environ.get("MT5_GAP_PREPARED_DIR")
    if directory is None:
        unavailable("MT5_GAP_PREPARED_DIR must be set")
    output = Path(directory)
    prepared = json.loads((output / "provenance.json").read_text())
    fixture = tickgen_gap.load()
    tickgen_gap.verify_native(output / prepared["snapshot"], fixture, read_only=False)
    assert prepared["symbol"] == fixture.provenance["symbol"]
    assert sha256(CHECKOUT / EA_SOURCE) == prepared["source_sha256"][EA_SOURCE]
    running = subprocess.run(
        ["podman", "inspect", "--format", "{{.Image}} {{.State.Running}}", prepared["container"]],
        capture_output=True,
        text=True,
        check=True,
    )
    assert running.stdout.split() == [prepared["image_id"], "true"]
    module = sys.modules[__name__]
    monkeypatch.setattr(module, "SYMBOL", prepared["symbol"])
    monkeypatch.setattr(module, "HUB_URL", f"ws://127.0.0.1:{prepared['port']}")
    monkeypatch.setattr(module, "RAW_DIR", str(output))

    yield prepared


@pytest.fixture(scope="module")
def provenance() -> dict:
    import mt5connector.client

    if SYMBOL is None or EXPORT_DIR is None or RAW_DIR is None:
        unavailable("MT5_LIVE_HUB_SYMBOL, MT5_TICK_EXPORT_DIR and MT5_TICK_RAW_DIR must be set")
    assert Path(mt5connector.client.__file__).resolve().is_relative_to(CHECKOUT)
    path = Path(RAW_DIR) / "provenance.json"
    if not path.is_file():
        unavailable(f"{path} is missing")
    prepared = json.loads(path.read_text())
    image_id = subprocess.run(
        ["podman", "image", "inspect", "--format", "{{.Id}}", prepared["image"]],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    running = subprocess.run(
        ["podman", "inspect", "--format", "{{.Image}} {{.State.Running}}", prepared["container"]],
        capture_output=True,
        text=True,
    )
    if running.returncode != 0:
        unavailable(f"the candidate container {prepared['container']} is not there")
    assert running.stdout.split() == [prepared["image_id"], "true"]
    assert image_id == prepared["image_id"]
    assert sha256(CHECKOUT / EA_SOURCE) == prepared["source_sha256"][EA_SOURCE]
    assert prepared["image_ticks_sha256"] == prepared["source_sha256"][EA_SOURCE]
    assert HUB_URL.rstrip("/").endswith(f":{prepared['port']}")
    assert prepared["symbol"] == SYMBOL
    return prepared


@pytest.fixture(scope="module")
def weeks(provenance) -> list[tuple[Export, Read]]:
    exports = [load_export(Path(EXPORT_DIR), week) for week in WEEKS]

    async def reads(session: HubSession) -> list[Read]:
        answered = []
        for export in exports:
            first, last = export.bars[0][0], export.bars[-1][0]
            start, end = CLOCK.to_utc(first), CLOCK.to_utc(last) + MINUTE_S - 1
            bars = [bar_points(bar, export.digits) for bar in await m1(session, start, end)]
            before = [
                bar_points(bar, export.digits)
                for bar in await m1(session, start - WEEK_S, start - 1)
            ]
            direction = last_non_doji(before)
            assert direction is not None, f"no non-doji in the week before {export.week.job}"
            ticks = await every_tick(session, start * NS, (end + 1) * NS - 1)
            answered.append(Read(bars, direction, by_minute(ticks)))
        return answered

    try:
        answered = asyncio.run(session_reads(reads))
    except OSError as failure:
        unavailable(f"no hub answers at {HUB_URL}: {failure}")
    return list(zip(exports, answered, strict=True))


def fitted(export: Export, read: Read) -> list[tuple[tuple, int]]:
    """Each exported bar with its direction, the week before resolving the first."""
    directions = oracle.directions([bar[1:6] for bar in export.bars], read.last_direction)
    return list(zip(export.bars, directions, strict=True))


def candidate_minute(read: Read, broker_open: int) -> list[tuple]:
    return read.minutes.get(CLOCK.to_utc(broker_open), [])


def bid_points(rows: list[tuple], digits: int) -> list[int]:
    return [tickgen_capture.points(row[2], digits) for row in rows]


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_the_terminals_m1_bars_equal_each_exports_inputs_field_for_field(weeks):
    for export, read in weeks:
        exported = {bar[0]: bar for bar in export.bars}
        held = {bar[0]: bar for bar in read.bars}

        assert len(exported) == len(export.bars) == export.week.minutes
        assert len(held) == len(read.bars)
        assert held == exported


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_every_exported_minute_emits_the_fitted_rules_count_and_bids(weeks):
    for export, read in weeks:
        deficits = 0
        for bar, d in fitted(export, read):
            t, o, h, low, c, v, _spread = bar
            expected = oracle.bids(o, h, low, c, v, d)
            emitted = bid_points(candidate_minute(read, t), export.digits)

            assert emitted == expected, f"{export.week.job} minute {t}"
            deficits += len(export.ticks[t]) == v - 1

        assert deficits == export.week.deficit
        assert sum(len(rows) for rows in read.minutes.values()) == sum(
            len(oracle.bids(*bar[1:6], d)) for bar, d in fitted(export, read)
        )


def embeds(points: list[int], path: list[int]) -> bool:
    remaining = iter(path)
    return all(any(price == point for price in remaining) for point in points)


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_full_volume_minutes_meet_the_export_within_a_point_and_embed_its_scaffold(weeks):
    for export, read in weeks:
        scored = 0
        within = 0
        scaffolds = 0
        embedded = 0
        for bar, d in fitted(export, read):
            t, o, h, low, c, v, _spread = bar
            observed = [bid for _stamp, bid in export.ticks[t]]
            if len(observed) == v:
                scored += 1
                emitted = bid_points(candidate_minute(read, t), export.digits)
                within += len(emitted) == len(observed) and all(
                    abs(a - b) <= 1 for a, b in zip(emitted, observed, strict=True)
                )
                if v >= 4:
                    scaffolds += 1
                    embedded += embeds(oracle.scaffold(o, h, low, c, v, d), observed)

        assert scored == export.week.full_volume
        assert (scaffolds, embedded) == (export.week.scaffolds, export.week.scaffolds)
        if export.week.within_one_point == export.week.full_volume:
            assert within == scored
        else:
            assert within >= export.week.within_one_point


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_every_minute_follows_its_emitted_count_schedule_and_meets_equal_count_export_stamps(
    weeks,
):
    for export, read in weeks:
        compared = 0
        for bar, _d in fitted(export, read):
            t, v = bar[0], bar[5]
            emitted = [row[1] for row in candidate_minute(read, t)]
            schedule = [
                CLOCK.to_utc_msc(t * 1000 + offset)
                for offset in oracle.offsets_ms(t, v, len(emitted))
            ]
            observed = [CLOCK.to_utc_msc(stamp) for stamp, _bid in export.ticks[t]]

            assert emitted == schedule, f"{export.week.job} minute {t}"
            if len(observed) == len(emitted):
                compared += 1
                assert all(
                    abs(a - b) <= 1 for a, b in zip(emitted, observed, strict=True)
                ), f"{export.week.job} minute {t}"

        assert compared > 0


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_the_worked_rising_doji_minute_emits_its_registered_path(weeks):
    export, read = weeks[0]
    bar, direction = next((bar, d) for bar, d in fitted(export, read) if bar[0] == WORKED_MINUTE)
    _time, opened, high, low, closed, volume, _spread = bar
    assert opened == closed and high > low and volume > 1
    assert direction == 1
    assert oracle.bids(*bar[1:6], 1) != oracle.bids(*bar[1:6], -1)
    assert [bid for _stamp, bid in export.ticks[WORKED_MINUTE]] == WORKED_PATH

    assert bid_points(candidate_minute(read, WORKED_MINUTE), export.digits) == WORKED_PATH


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_every_emitted_ask_is_its_bid_plus_the_bars_spread_at_the_symbols_digits(weeks):
    for export, read in weeks:
        point = 10.0**-export.digits
        for bar in export.bars:
            for row in candidate_minute(read, bar[0]):
                bid, ask = row[2], row[3]

                assert ask == round(ask, export.digits)
                assert tickgen_capture.points(ask, export.digits) == tickgen_capture.points(
                    oracle.ask(bid, bar[6], point, export.digits), export.digits
                ), f"{export.week.job} minute {bar[0]}"


@pytest.mark.category(Category.HISTORY_ACCEPTANCE)
def test_a_doji_read_alone_goes_opposite_the_rising_bar_before_its_window(weeks):
    export, _read = weeks[0]
    selected = None
    last_moving = None
    for bar in export.bars:
        t, o, h, low, c, v, _spread = bar
        if (
            selected is None
            and c == o
            and v >= 4
            and h - o > 1
            and o - low > 1
            and last_moving is not None
            and last_moving[4] > last_moving[1]
            and oracle.bids(o, h, low, c, v, -1) != oracle.bids(o, h, low, c, v, 1)
        ):
            selected = (last_moving, bar)
        if c != o:
            last_moving = bar
    if selected is None:
        pytest.fail(f"no qualifying doji in {export.week.job}")
    predecessor, doji = selected
    opened = CLOCK.to_utc(doji[0])

    async def reads(session: HubSession):
        narrow = await every_tick(session, opened * NS, (opened + MINUTE_S) * NS - 1)
        wide = await every_tick(
            session, CLOCK.to_utc(predecessor[0]) * NS, (opened + MINUTE_S) * NS - 1
        )
        return by_minute(narrow).get(opened, []), by_minute(wide).get(opened, [])

    narrow, wide = asyncio.run(session_reads(reads))

    assert narrow == wide
    assert bid_points(narrow, export.digits) == oracle.bids(*doji[1:6], -1)


@pytest.mark.category(Category.HISTORY_GAP)
def test_a_tick_era_gap_generates_wholly_and_fitting_real_minutes_stay_unchanged(gap_provenance):
    fixture = gap_provenance["fixture"]
    capture = tickgen_capture.load(Path(RAW_DIR) / fixture["directory"], fixture["label"])
    raw = capture.minutes()
    start, empty = fixture["start"], fixture["empty"]
    digits = tickgen_gap.load().provenance["digits"]

    async def reads(session: HubSession):
        return await session.deferring(
            calls.Call.COPY_TICKS_RANGE,
            symbol=SYMBOL,
            date_from=CLOCK.to_utc(start) * NS,
            date_to=(CLOCK.to_utc(empty) + MINUTE_S) * NS - 1,
            flags=mirror.COPY_TICKS_ALL,
        )

    result = asyncio.run(session_reads(reads))
    answered = by_minute(result.result)
    marked = []
    direction = None
    for minute, opened, high, low, closed, volume, spread, _real_volume in capture.bars:
        moved = oracle.sign(closed - opened)
        if moved:
            direction = moved
        d = moved if moved else (-direction if direction is not None else 1)
        if start <= minute <= empty:
            rows = raw.get(minute, [])
            fits = bool(rows) and all(low <= tick[2] <= high for tick in rows)
            fits = fits and rows[0][2] == opened and rows[-1][2] == closed
            fits = fits and sum(bool(tick[6] & mirror.TICK_FLAG_BID) for tick in rows) == volume
            utc = CLOCK.to_utc(minute)
            if fits:
                expected = [
                    (CLOCK.to_utc(tick[0]), CLOCK.to_utc_msc(tick[1]), *tick[2:]) for tick in rows
                ]
                assert answered.get(utc, []) == expected
            else:
                marked.append(utc)
                bids = oracle.bids(
                    *(
                        tickgen_capture.points(price, digits)
                        for price in (opened, high, low, closed)
                    ),
                    volume,
                    d,
                )
                offsets = oracle.offsets_ms(minute, volume, len(bids))
                expected = []
                for bid, offset in zip(bids, offsets, strict=True):
                    stamp = CLOCK.to_utc_msc(minute * 1000 + offset)
                    price = round(bid / 10**digits, digits)
                    expected.append(
                        (
                            stamp // 1000,
                            stamp,
                            price,
                            oracle.ask(price, spread, 10.0**-digits, digits),
                            0.0,
                            0,
                            6,
                            0.0,
                        )
                    )
                assert answered.get(utc, []) == expected
    assert CLOCK.to_utc(empty) in marked
    assert result.generated_minutes == tuple(marked)
    assert result.served_through == (CLOCK.to_utc(empty) + 60) * NS - 1
