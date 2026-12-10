"""Registry typing agrees with instrument construction without requiring a full definition."""

import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.instruments import Cfd
from venue_doubles import account_info, listing, relayed_sessions, symbol_info, symbol_margin_rates

from mt5connector.client import instrument_type_for_symbol
from mt5connector.client.connection import AccountSnapshot
from mt5connector.client.errors import MT5InstrumentError
from mt5connector.client.parsing import parse_symbol_info
from mt5connector.client.sessions import parse_sessions
from mt5connector.wire import calls, mirror

TRADED_MODES = (
    mirror.SYMBOL_CALC_MODE_FOREX,
    mirror.SYMBOL_CALC_MODE_FOREX_NO_LEVERAGE,
    mirror.SYMBOL_CALC_MODE_CFD,
    mirror.SYMBOL_CALC_MODE_CFDINDEX,
    mirror.SYMBOL_CALC_MODE_CFDLEVERAGE,
)
UNTYPED_MODES = (
    mirror.SYMBOL_CALC_MODE_FUTURES,
    mirror.SYMBOL_CALC_MODE_EXCH_STOCKS,
    mirror.SYMBOL_CALC_MODE_EXCH_FUTURES,
    mirror.SYMBOL_CALC_MODE_EXCH_OPTIONS,
    mirror.SYMBOL_CALC_MODE_EXCH_OPTIONS_MARGIN,
    mirror.SYMBOL_CALC_MODE_EXCH_BONDS,
    mirror.SYMBOL_CALC_MODE_EXCH_STOCKS_MOEX,
    mirror.SYMBOL_CALC_MODE_EXCH_BONDS_MOEX,
    mirror.SYMBOL_CALC_MODE_SERV_COLLATERAL,
)


def build(info, *, account=None, rates=None):
    return parse_symbol_info(
        info,
        Venue("MT5_TEST"),
        AccountSnapshot.from_mt5(account_info() if account is None else account),
        Decimal(0),
        {},
        parse_sessions(relayed_sessions()),
        0,
        symbol_margin_rates() if rates is None else rates,
    )


@pytest.mark.parametrize("mode", TRADED_MODES)
def test_each_traded_mode_has_the_type_its_definition_builds(mode):
    info = listing(symbol_info(trade_calc_mode=mode))

    assert instrument_type_for_symbol(info) is type(build(info)) is Cfd
    assert instrument_type_for_symbol(SimpleNamespace(trade_calc_mode=mode)) is Cfd


@pytest.mark.parametrize(
    ("fixture", "symbol"),
    [
        ("mt5_definition_0_18_0.json", "EURUSD.r"),
        ("mt5_definition_0_19_0.json", "AUDCAD+"),
        ("mt5_definition_0_19_0.json", "USDCAD+"),
    ],
)
def test_each_recorded_symbol_has_the_type_its_definition_builds(fixture, symbol):
    captured = json.loads((Path(__file__).parent / "fixtures" / fixture).read_text())
    row = next(row for row in captured["symbols_get"] if row["name"] == symbol)
    listing_type = calls.STRUCT_TYPES[calls.CALLS[calls.Call.SYMBOLS_GET].layout.name]
    info = listing_type(**row)
    rates = symbol_margin_rates()
    if "symbol_margin_rate" in captured:
        rates = symbol_margin_rates(**captured["symbol_margin_rate"][symbol])
    instrument = build(info, account=account_info(**captured["account_info"]), rates=rates)

    assert instrument_type_for_symbol(info) is type(instrument) is Cfd


@pytest.mark.parametrize("mode", UNTYPED_MODES)
def test_an_untraded_mode_has_no_type_and_its_definition_still_refuses_it(mode):
    info = listing(symbol_info(trade_calc_mode=mode))

    assert instrument_type_for_symbol(info) is None
    with pytest.raises(MT5InstrumentError, match="is not one this adapter trades"):
        build(info)


def test_a_registry_entry_missing_the_calculation_mode_has_no_type():
    assert instrument_type_for_symbol(SimpleNamespace(name="EURUSD")) is None


def test_an_unknown_calculation_mode_has_no_type():
    assert instrument_type_for_symbol(SimpleNamespace(trade_calc_mode=-1)) is None


def test_the_definition_builder_uses_the_public_type_decision(monkeypatch):
    class ChosenCfd(Cfd):
        pass

    monkeypatch.setattr(
        "mt5connector.client.parsing.instrument_type_for_symbol", lambda info: ChosenCfd
    )

    assert type(build(symbol_info())) is ChosenCfd
