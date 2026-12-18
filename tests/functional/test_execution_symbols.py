"""Burst preparation selects eligible currency pairs without probing other instruments."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from functional import execution_burst
from functional.certify import FillCapability
from mt5connector.wire import calls, mirror


def symbol(name: str, **overrides) -> SimpleNamespace:
    return SimpleNamespace(
        **{
            "name": name,
            "trade_calc_mode": mirror.SYMBOL_CALC_MODE_FOREX,
            "trade_mode": mirror.SYMBOL_TRADE_MODE_FULL,
            "volume_min": 0.01,
            "filling_mode": FillCapability.FOK,
        }
        | overrides
    )


async def test_selects_first_ten_eligible_pairs_without_reading_non_pair_quotes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 1_800_000_000
    monkeypatch.setattr(execution_burst.time, "time", lambda: now)
    non_pairs = [
        symbol(
            f"000-EURUSD-{index:03}",
            trade_calc_mode=mirror.SYMBOL_CALC_MODE_CFD,
        )
        for index in range(105)
    ]
    unsuitable = [
        symbol("100-stale"),
        symbol("101-age-60"),
        symbol("102-zero-bid"),
        symbol("103-zero-ask"),
        symbol("104-filling", filling_mode=0),
        symbol("105-zero-volume", volume_min=0),
        symbol("106-negative-volume", volume_min=-0.01),
        symbol("107-close-only", trade_mode=mirror.SYMBOL_TRADE_MODE_CLOSEONLY),
    ]
    fresh = [
        symbol(
            f"200-pair-{index:02}",
            trade_calc_mode=(
                mirror.SYMBOL_CALC_MODE_FOREX
                if index % 2 == 0
                else mirror.SYMBOL_CALC_MODE_FOREX_NO_LEVERAGE
            ),
            filling_mode=FillCapability.FOK if index % 2 == 0 else FillCapability.IOC,
            volume_min=(index + 1) / 100,
        )
        for index in range(11)
    ]
    listing = list(reversed(non_pairs + unsuitable + fresh))
    ticks = {
        row.name: SimpleNamespace(time=now - 61, bid=1.0, ask=1.1) for row in non_pairs + unsuitable
    }
    ticks["101-age-60"] = SimpleNamespace(time=now - 60, bid=1.0, ask=1.1)
    ticks["102-zero-bid"] = SimpleNamespace(time=now, bid=0, ask=1.1)
    ticks["103-zero-ask"] = SimpleNamespace(time=now, bid=1.0, ask=0)
    ticks.update({row.name: SimpleNamespace(time=now - 1, bid=1.0, ask=1.1) for row in fresh})
    quote_reads: list[str] = []

    async def deferring(call: calls.Call, **arguments) -> SimpleNamespace:
        if call == calls.Call.SYMBOLS_GET:
            return SimpleNamespace(result=listing)
        assert call == calls.Call.SYMBOL_INFO_TICK
        quote_reads.append(arguments["symbol"])
        return SimpleNamespace(result=ticks[arguments["symbol"]])

    burst = execution_burst.Burst(
        SimpleNamespace(redact=str), "terminal", 9000, {}, nodes=5, symbols=10, rounds=3
    )
    burst.control = SimpleNamespace(deferring=AsyncMock(side_effect=deferring))

    await burst._select_symbols()

    assert burst.symbols == [f"200-pair-{index:02}" for index in range(10)]
    assert burst.volume == {f"200-pair-{index:02}": (index + 1) / 100 for index in range(10)}
    assert set(quote_reads).isdisjoint(row.name for row in non_pairs)
    assert quote_reads == [
        "100-stale",
        "101-age-60",
        "102-zero-bid",
        "103-zero-ask",
        *(f"200-pair-{index:02}" for index in range(10)),
    ]
