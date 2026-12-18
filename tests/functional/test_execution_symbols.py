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
            "currency_base": "AUD",
            "currency_profit": "CAD",
            "currency_margin": "AUD",
            "trade_calc_mode": mirror.SYMBOL_CALC_MODE_CFD,
            "trade_mode": mirror.SYMBOL_TRADE_MODE_FULL,
            "volume_min": 0.01,
            "filling_mode": FillCapability.FOK,
        }
        | overrides
    )


@pytest.mark.parametrize("symbol_count", [10, 11])
async def test_selects_first_eligible_pairs_without_reading_non_pair_quotes(
    monkeypatch: pytest.MonkeyPatch,
    symbol_count: int,
) -> None:
    now = 1_800_000_000
    monkeypatch.setattr(execution_burst.time, "time", lambda: now)
    non_pairs = [
        symbol(
            f"000-stock-{index:03}",
            currency_base="USD",
            currency_profit="USD",
            currency_margin="USD",
        )
        for index in range(105)
    ]
    non_pairs.append(
        symbol("AUS200.a", currency_base="USD", currency_profit="AUD", currency_margin="AUD")
    )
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
            name,
            currency_base=base,
            currency_profit=profit,
            currency_margin=base,
            trade_calc_mode=(
                mirror.SYMBOL_CALC_MODE_FOREX_NO_LEVERAGE
                if base == "XBR"
                else mirror.SYMBOL_CALC_MODE_CFD
            ),
            filling_mode=FillCapability.FOK if index % 2 == 0 else FillCapability.IOC,
            volume_min=(index + 1) / 100,
        )
        for index, (name, base, profit) in enumerate(
            [
                ("AUDCAD.a", "AUD", "CAD"),
                ("AUDCHF.a", "AUD", "CHF"),
                ("AUDJPY.a", "AUD", "JPY"),
                ("AUDNZD.a", "AUD", "NZD"),
                ("AUDSGD.a", "AUD", "SGD"),
                ("AUDUSD.a", "AUD", "USD"),
                ("CADCHF.a", "CAD", "CHF"),
                ("CADJPY.a", "CAD", "JPY"),
                ("CHFJPY.a", "CHF", "JPY"),
                ("CHFSGD.a", "CHF", "SGD"),
                ("XBRUSD.a", "XBR", "USD"),
                ("ZARUSD.a", "ZAR", "USD"),
            ]
        )
    ]
    listing = list(reversed(non_pairs + unsuitable + fresh))
    ticks = {row.name: SimpleNamespace(time=now, bid=1.0, ask=1.1) for row in non_pairs}
    ticks.update({row.name: SimpleNamespace(time=now - 61, bid=1.0, ask=1.1) for row in unsuitable})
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
        SimpleNamespace(redact=str), "terminal", 9000, {}, nodes=5, symbols=symbol_count, rounds=3
    )
    burst.control = SimpleNamespace(deferring=AsyncMock(side_effect=deferring))

    await burst._select_symbols()

    assert burst.symbols == [row.name for row in fresh[:symbol_count]]
    assert burst.volume == {row.name: row.volume_min for row in fresh[:symbol_count]}
    assert set(quote_reads).isdisjoint(row.name for row in non_pairs)
    assert quote_reads == [
        "100-stale",
        "101-age-60",
        "102-zero-bid",
        "103-zero-ask",
        *(row.name for row in fresh[:symbol_count]),
    ]
