"""A category's flatten of the login: its own magics closed and reported, any other refused."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from functional import certify, execution_burst
from functional.__main__ import OWN_MAGICS, flatten_own
from functional.certify import CertificationError
from mt5connector.wire import calls, mirror
from mt5connector.wire.push_wire import CommandSide

DONE = (SimpleNamespace(result={"retcode": mirror.TRADE_RETCODE_DONE}),)


class Login:
    """The account a hub session reads, whose closes and cancels the venue fills at once."""

    def __init__(self, positions=(), orders=()):
        self.positions = list(positions)
        self.orders = list(orders)
        self.sent = []

    async def deferring(self, call, **arguments):
        if call == calls.Call.POSITIONS_GET:
            result = self.positions.copy()
        elif call == calls.Call.ORDERS_GET:
            result = self.orders.copy()
        elif call == calls.Call.CLOSE:
            self.sent.append((call, arguments))
            self.positions = [
                position
                for position in self.positions
                if position.identifier != arguments["position"]
            ]
            result = DONE
        elif call == calls.Call.CANCEL:
            self.sent.append((call, arguments))
            self.orders = [
                order for order in self.orders if order.ticket not in arguments["tickets"]
            ]
            result = DONE
        else:
            raise AssertionError(call)
        return SimpleNamespace(result=result)


def position(identifier, magic, kind=mirror.POSITION_TYPE_BUY):
    return SimpleNamespace(
        identifier=identifier, symbol="BTCUSD.a", magic=magic, volume=0.01, type=kind
    )


def order(ticket, magic):
    return SimpleNamespace(ticket=ticket, symbol="BTCUSD.a", magic=magic)


async def test_a_position_of_a_certification_magic_is_closed_and_reported_then_the_login_is_flat():
    login = Login(positions=[position(7, certify.MAGIC)])
    reports = []
    await flatten_own(login, reports.append)
    assert login.positions == []
    assert login.sent == [
        (
            calls.Call.CLOSE,
            {
                "symbol": "BTCUSD.a",
                "magic": certify.MAGIC,
                "comment": "",
                "position": 7,
                "side": CommandSide.SELL,
                "volume": 0.01,
                "deviation": 50,
            },
        )
    ]
    assert any("7" in report and str(certify.MAGIC) in report for report in reports)


async def test_an_own_sell_is_closed_with_a_buy_and_an_own_order_is_cancelled():
    burst_node = execution_burst.MAGIC + 3
    login = Login(
        positions=[position(8, burst_node, mirror.POSITION_TYPE_SELL)],
        orders=[order(9, burst_node)],
    )
    await flatten_own(login, lambda report: None)
    assert login.positions == []
    assert login.orders == []
    assert [(call, arguments.get("side")) for call, arguments in login.sent] == [
        (calls.Call.CANCEL, None),
        (calls.Call.CLOSE, CommandSide.BUY),
    ]


@pytest.mark.parametrize("foreign", ["position", "order"])
async def test_anything_of_another_magic_is_left_as_found_and_refused(foreign):
    if foreign == "position":
        login = Login(positions=[position(7, certify.MAGIC), position(8, 0)])
    else:
        login = Login(positions=[position(7, certify.MAGIC)], orders=[order(9, 0)])
    with pytest.raises(CertificationError):
        await flatten_own(login, lambda report: None)
    assert [arguments["magic"] for _call, arguments in login.sent] == [certify.MAGIC]
    assert [*login.positions, *login.orders] != []


def test_the_own_magics_are_every_magic_the_cases_trade_under(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "live"))
    import test_hub_live

    burst = {execution_burst.MAGIC + node for node in range(5)}
    assert {certify.MAGIC, test_hub_live.MAGIC, *burst} == OWN_MAGICS
