"""A completed hub call, including a history window's completion metadata."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Answered[T]:
    """Typed results and the terminal error, with history boundaries when applicable."""

    result: T
    last_error: int
    served_through: int | None = None
    generated_minutes: tuple[int, ...] = ()
