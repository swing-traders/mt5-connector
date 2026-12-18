"""Completed history windows and their binary metadata."""

from dataclasses import dataclass

import numpy as np

from .binary import CodecError, Reader, Writer


@dataclass(frozen=True, slots=True)
class HistoryRows:
    """Rows with an inclusive served boundary and generated minute opens.

    Boundaries preserve the caller's nanoseconds. Generated minute opens use epoch seconds.
    """

    rows: np.ndarray
    served_through: int
    generated_minutes: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class NativeHistoryRows(HistoryRows):
    """An EA result with the terminal clock sample that bounds every native chunk."""

    sampled_at: int


def read_history(reader: Reader, count: int, dtype: np.dtype) -> HistoryRows:
    through = reader.i64("served_through")
    minutes = tuple(reader.i64("generated_minute") for _ in range(reader.u32("generated_minutes")))
    rows = np.frombuffer(reader.raw(count * dtype.itemsize, "rows"), dtype=dtype)
    return HistoryRows(rows, through, minutes)


def write_history(value: HistoryRows, dtype: np.dtype) -> tuple[int, bytes]:
    writer = Writer()
    writer.i64(value.served_through)
    writer.u32(len(value.generated_minutes))
    for minute in value.generated_minutes:
        writer.i64(minute)
    writer.raw(np.ascontiguousarray(value.rows, dtype=dtype).tobytes())
    return len(value.rows), writer.payload()


def join_history(parts: list[HistoryRows]) -> HistoryRows:
    if any(part.served_through != parts[0].served_through for part in parts[1:]):
        raise CodecError("history parts disagree on the served boundary")
    return HistoryRows(
        np.concatenate([part.rows for part in parts]),
        parts[0].served_through,
        tuple(dict.fromkeys(minute for part in parts for minute in part.generated_minutes)),
    )
