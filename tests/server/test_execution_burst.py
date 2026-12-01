"""The burst driver's symbol selection, and its cleanup after a failed run against a real hub
and fake EAs."""

import asyncio
import time
from types import SimpleNamespace

from ea_wire import FakeEa, answer, arguments_of, zeroed
from hub_doubles import run_hub, verified
from mirror_samples import BROKER_EPOCH

from functional import execution_burst
from functional.certify import FillCapability
from functional.execution_burst import FRESH_QUOTE_S, MAGIC, Burst, cleaned
from mt5connector.server.wire import binary, calls, mirror
from mt5connector.server.wire.push_wire import ChartRole, TransactionType

Call = calls.Call
VOLUME = 0.01


def position(ticket: int, magic: int) -> dict:
    return zeroed(
        calls.CALLS[Call.POSITIONS_GET].layout,
        ticket=ticket,
        magic=magic,
        symbol="EURUSD",
        volume=VOLUME,
        type=mirror.POSITION_TYPE_BUY,
    )


async def serve_account(account: FakeEa, held: dict[int, dict]) -> None:
    while True:
        request = await account.request(timeout=None)
        call, _arguments = arguments_of(request)
        if call is Call.POSITIONS_GET:
            await account.send(answer(request.request_id, call, list(held.values())))
        else:
            await account.send(answer(request.request_id, call, []))


async def serve_quotes(publisher: FakeEa) -> None:
    while True:
        request = await publisher.request(timeout=None)
        quote = {
            "time": BROKER_EPOCH,
            "bid": 1.085,
            "ask": 1.0851,
            "last": 0.0,
            "volume": 0,
            "time_msc": BROKER_EPOCH * 1000,
            "flags": 6,
            "volume_real": 0.0,
        }
        await publisher.send(answer(request.request_id, Call.SYMBOL_INFO_TICK, quote))


async def serve_orders(
    execution: FakeEa, publisher: FakeEa, held: dict[int, dict], closed: list
) -> None:
    """Closes the position each order names, answers it sent, then has the symbol's publisher
    publish its verdict."""
    request_id = 500
    while True:
        request = await execution.request(timeout=None)
        order = arguments_of(request)[1]["request"]
        request_id += 1
        closed.append((order["position"], order["volume"]))
        del held[order["position"]]
        sent = zeroed(
            binary.TRADE_RESULT, retcode=mirror.TRADE_RETCODE_PLACED, request_id=request_id
        )
        await execution.send(answer(request.request_id, Call.ORDER_SEND, sent))
        await publisher.send(
            binary.TradeTransaction(
                zeroed(binary.TRADE_TRANSACTION, type=TransactionType.REQUEST),
                zeroed(binary.TRADE_REQUEST, magic=order["magic"], symbol=order["symbol"]),
                zeroed(
                    binary.TRADE_RESULT, retcode=mirror.TRADE_RETCODE_DONE, request_id=request_id
                ),
            )
        )


async def test_cleanup_after_a_failure_closes_every_position_by_its_verdict(monkeypatch):
    # The settlement bound the cleanup waits out before reading the account, and within which the
    # login must read flat twice one second apart.
    monkeypatch.setattr(execution_burst, "SETTLE_SECONDS", 2.0)
    hub, server, port = await run_hub()
    held = {101: position(101, MAGIC), 102: position(102, MAGIC + 1)}
    closed = []
    async with verified(port) as spawner:
        account = await FakeEa.connect(port, ChartRole.ACCOUNT, "EURUSD")
        publisher = await FakeEa.connect(port, ChartRole.PUBLISHER, "EURUSD")
        execution = await FakeEa.connect(port, ChartRole.EXECUTION, "EURUSD")
        serving = [
            asyncio.create_task(serve_account(account, held)),
            asyncio.create_task(serve_quotes(publisher)),
            asyncio.create_task(serve_orders(execution, publisher, held, closed)),
        ]
        burst = Burst(
            SimpleNamespace(redact=lambda message: message),
            None,
            port,
            {},
            nodes=2,
            symbols=1,
            rounds=1,
        )
        burst.filling["EURUSD"] = mirror.ORDER_FILLING_FOK

        flat = await cleaned(burst)

        assert flat is True
        assert closed == [(101, VOLUME), (102, VOLUME)]
        assert held == {}
        for task in serving:
            task.cancel()
        await asyncio.gather(*serving, return_exceptions=True)
        for ea in (account, publisher, execution):
            await ea.close()
        await spawner.close()
    server.close()


def listed(name: str, currency_base: str, currency_profit: str, **fields) -> SimpleNamespace:
    row = {
        "name": name,
        "currency_base": currency_base,
        "currency_profit": currency_profit,
        "trade_mode": mirror.SYMBOL_TRADE_MODE_FULL,
        "trade_calc_mode": 0,
        "volume_min": VOLUME,
        "filling_mode": FillCapability.FOK,
    }
    row.update(fields)
    return SimpleNamespace(**row)


async def test_the_burst_trades_the_first_ten_symbols_tradeable_now_whatever_their_currencies():
    now = time.time()
    pairs = [f"{base}USD" for base in ("AUD", "CAD", "CHF", "EUR", "GBP", "NOK", "NZD", "SEK")]
    listing = [
        listed("ZARUSD", "ZAR", "USD"),
        *(listed(name, name[:3], "USD") for name in pairs),
        listed("JPYUSD", "JPY", "USD", filling_mode=FillCapability.IOC),
        # A stock: its base and profit currencies are one.
        listed("AAPL", "USD", "USD"),
        listed("AAA", "EUR", "USD", trade_mode=mirror.SYMBOL_TRADE_MODE_FULL - 1),
        listed("AAB", "EUR", "USD", volume_min=0.0),
        listed("AAC", "EUR", "USD", filling_mode=0),
        listed("AAD", "EUR", "USD"),
        listed("AAE", "EUR", "USD"),
    ]
    quotes = {
        name: SimpleNamespace(bid=1.0, ask=1.1, time=now) for name in [row.name for row in listing]
    }
    quotes["AAD"] = SimpleNamespace(bid=1.0, ask=1.1, time=now - FRESH_QUOTE_S - 1)
    quotes["AAE"] = SimpleNamespace(bid=1.0, ask=0.0, time=now)

    async def read(call, **arguments):
        if call is execution_burst.calls.Call.SYMBOLS_GET:
            return listing
        else:
            return quotes[arguments["symbol"]]

    burst = Burst(
        SimpleNamespace(redact=lambda message: message),
        None,
        None,
        {},
        nodes=1,
        symbols=10,
        rounds=1,
    )
    burst.read = read

    await burst._select_symbols()

    assert burst.symbols == [
        "AAPL",
        "AUDUSD",
        "CADUSD",
        "CHFUSD",
        "EURUSD",
        "GBPUSD",
        "JPYUSD",
        "NOKUSD",
        "NZDUSD",
        "SEKUSD",
    ]
    assert burst.volume == dict.fromkeys(burst.symbols, VOLUME)
    assert burst.filling == {
        **dict.fromkeys(["AAPL", *pairs], mirror.ORDER_FILLING_FOK),
        "JPYUSD": mirror.ORDER_FILLING_IOC,
    }
