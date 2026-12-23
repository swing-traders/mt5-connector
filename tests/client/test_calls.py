"""The hub's call registry: the calls, who serves each and under which deadline, their arguments and
answers on the wire, and the results a session hands back."""

import struct

import numpy as np
import pytest

from mt5connector.wire import binary, calls, mirror
from mt5connector.wire.binary import CodecError, Writer
from mt5connector.wire.history_result import HistoryRows
from mt5connector.wire.history_wire import BARS, TICK_TIMEFRAME, Series
from mt5connector.wire.push_wire import (
    BracketKind,
    ChartRole,
    CommandKind,
    CommandSide,
    CommandSlot,
    TransactionType,
)

Call = calls.Call
ArgType = calls.ArgType
_TICKS = np.dtype(list(mirror.TICKS.dtype))
_BARS = np.dtype(list(BARS.dtype))

ACCOUNT_CALLS = {
    Call.ACCOUNT_INFO,
    Call.TERMINAL_INFO,
    Call.SYMBOLS_GET,
    Call.SYMBOL_MARGIN_RATE,
    Call.POSITIONS_GET,
    Call.ORDERS_GET,
    Call.HISTORY_ORDERS_GET,
    Call.HISTORY_DEALS_GET,
}
# The symbol's history, which the history EA reads in its own thread.
HISTORY_CALLS = {Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE, Call.RANGES}
# A position's deals, which the history EA answers at once.
HISTORY_DEALS_CALLS = {Call.HISTORY_DEALS_RECOVER}
PUBLISHER_CALLS = {Call.SYMBOL_INFO, Call.SYMBOL_INFO_TICK}
# The order intents, the execution EA's commands.
COMMAND_CALLS = {Call.SUBMIT, Call.CLOSE, Call.BRACKET, Call.MODIFY, Call.CANCEL}
EXECUTION_CALLS = COMMAND_CALLS | {Call.OUTCOMES, Call.BRACKETS}
HUB_CALLS = {Call.COMMISSION_SCHEDULE, Call.TRADING_SESSIONS}


def zeroed(layout: binary.Layout, **values) -> dict:
    """A record of the layout with every member zero, as MQL5 initialises a struct, but `values`."""
    record = {}
    for member in layout.members:
        if member.declared is mirror.MqlType.STRING:
            record[member.name] = ""
        elif member.declared is mirror.MqlType.DOUBLE:
            record[member.name] = 0.0
        elif member.declared is mirror.MqlType.BOOL:
            record[member.name] = False
        elif member.declared is not None:
            record[member.name] = 0
    return record | values


def ticks(*milliseconds):
    rows = [(ms // 1000, 1.085, 1.08512, 0.0, 0, ms, 6, 0.0) for ms in milliseconds]
    return np.array(rows, dtype=_TICKS)


# ── The registry ──────────────────────────────────────────────────────────────


def test_margin_rates_decode_in_the_eight_terminal_order_kinds_order():
    writer = Writer()
    for value in range(1, 17):
        writer.f64(float(value))

    row = calls.CALLS[calls.Call.SYMBOL_MARGIN_RATE]
    answer = binary.Answer(1, 0, True, 0, 1, writer.payload())
    result = calls.typed(row, calls.joined(row, [calls.read_hub_result(row, answer)]))

    assert result.buy_initial == 1.0
    assert result.buy_maintenance == 2.0
    assert result.sell_initial == 3.0
    assert result.sell_maintenance == 4.0
    assert result.buy_limit_initial == 5.0
    assert result.buy_limit_maintenance == 6.0
    assert result.sell_limit_initial == 7.0
    assert result.sell_limit_maintenance == 8.0
    assert result.buy_stop_initial == 9.0
    assert result.buy_stop_maintenance == 10.0
    assert result.sell_stop_initial == 11.0
    assert result.sell_stop_maintenance == 12.0
    assert result.buy_stop_limit_initial == 13.0
    assert result.buy_stop_limit_maintenance == 14.0
    assert result.sell_stop_limit_initial == 15.0
    assert result.sell_stop_limit_maintenance == 16.0


def test_the_registry_serves_the_twenty_three_calls():
    assert {call.name.lower() for call in calls.CALLS} == {
        "account_info",
        "terminal_info",
        "symbols_get",
        "symbol_info",
        "symbol_info_tick",
        "positions_get",
        "orders_get",
        "history_orders_get",
        "history_deals_get",
        "submit",
        "close",
        "bracket",
        "modify",
        "cancel",
        "copy_rates_range",
        "copy_ticks_range",
        "ranges",
        "outcomes",
        "commission_schedule",
        "trading_sessions",
        "symbol_margin_rate",
        "history_deals_recover",
        "brackets",
    }


def test_each_call_is_served_by_the_role_the_design_gives_it():
    served = {}
    for call, row in calls.CALLS.items():
        served.setdefault(row.role, set()).add(call)

    assert served == {
        ChartRole.ACCOUNT: ACCOUNT_CALLS,
        ChartRole.PUBLISHER: PUBLISHER_CALLS,
        ChartRole.EXECUTION: EXECUTION_CALLS,
        ChartRole.HISTORY: HISTORY_CALLS | HISTORY_DEALS_CALLS,
        None: HUB_CALLS,
    }


def test_a_command_waits_under_the_command_deadline_the_history_under_its_own_the_rest_reads():
    waits = {call: row.wait for call, row in calls.CALLS.items()}

    assert set(calls.Wait) == {calls.Wait.READ, calls.Wait.COMMAND, calls.Wait.HISTORY}
    assert calls.HISTORY_BUSY_S == 900
    assert {call for call, wait in waits.items() if wait is calls.Wait.COMMAND} == COMMAND_CALLS
    assert {call for call, wait in waits.items() if wait is calls.Wait.HISTORY} == HISTORY_CALLS
    assert all(
        wait is calls.Wait.READ
        for call, wait in waits.items()
        if call not in HISTORY_CALLS | COMMAND_CALLS
    )


@pytest.mark.parametrize(
    ("call", "arguments"),
    [
        (
            Call.COPY_RATES_RANGE,
            [
                ("symbol", ArgType.STRING, True),
                ("timeframe", ArgType.INTEGER, True),
                ("date_from", ArgType.EPOCH_NS, True),
                ("date_to", ArgType.EPOCH_NS, True),
            ],
        ),
        (
            Call.COPY_TICKS_RANGE,
            [
                ("symbol", ArgType.STRING, True),
                ("date_from", ArgType.EPOCH_NS, True),
                ("date_to", ArgType.EPOCH_NS, True),
                ("flags", ArgType.INTEGER, True),
            ],
        ),
        (
            Call.HISTORY_DEALS_GET,
            [
                ("date_from", ArgType.EPOCH, False),
                ("date_to", ArgType.EPOCH, False),
                ("group", ArgType.STRING, False),
                ("ticket", ArgType.INTEGER, False),
                ("position", ArgType.INTEGER, False),
            ],
        ),
        (
            Call.SUBMIT,
            [
                ("symbol", ArgType.STRING, True),
                ("magic", ArgType.INTEGER, True),
                ("comment", ArgType.STRING, True),
                ("side", ArgType.INTEGER, True),
                ("kind", ArgType.INTEGER, True),
                ("volume", ArgType.DOUBLE, True),
                ("price", ArgType.DOUBLE, True),
                ("trigger", ArgType.DOUBLE, True),
                ("expiry", ArgType.EPOCH, True),
                ("deviation", ArgType.INTEGER, True),
            ],
        ),
        (
            Call.CLOSE,
            [
                ("symbol", ArgType.STRING, True),
                ("magic", ArgType.INTEGER, True),
                ("comment", ArgType.STRING, True),
                ("position", ArgType.INTEGER, True),
                ("side", ArgType.INTEGER, True),
                ("volume", ArgType.DOUBLE, True),
                ("deviation", ArgType.INTEGER, True),
            ],
        ),
        (
            Call.BRACKET,
            [
                ("symbol", ArgType.STRING, True),
                ("magic", ArgType.INTEGER, True),
                ("position", ArgType.INTEGER, True),
                ("slot", ArgType.INTEGER, True),
                ("generation", ArgType.INTEGER, True),
                ("sl", ArgType.DOUBLE, True),
                ("tp", ArgType.DOUBLE, True),
                ("expected_sl", ArgType.DOUBLE, True),
                ("expected_tp", ArgType.DOUBLE, True),
                ("kind", ArgType.INTEGER, True),
                ("volume", ArgType.DOUBLE, True),
            ],
        ),
        (Call.BRACKETS, [("symbol", ArgType.STRING, True)]),
        (
            Call.MODIFY,
            [
                ("symbol", ArgType.STRING, True),
                ("magic", ArgType.INTEGER, True),
                ("ticket", ArgType.INTEGER, True),
                ("kind", ArgType.INTEGER, True),
                ("price", ArgType.DOUBLE, True),
                ("trigger", ArgType.DOUBLE, True),
                ("expiry", ArgType.EPOCH, True),
            ],
        ),
        (
            Call.CANCEL,
            [
                ("symbol", ArgType.STRING, True),
                ("magic", ArgType.INTEGER, True),
                ("tickets", ArgType.TICKETS, True),
            ],
        ),
        (
            Call.OUTCOMES,
            [("symbol", ArgType.STRING, True), ("request_ids", ArgType.REQUEST_IDS, True)],
        ),
        (Call.RANGES, [("symbol", ArgType.STRING, True)]),
        (
            Call.HISTORY_DEALS_RECOVER,
            [("position", ArgType.INTEGER, True), ("symbol", ArgType.STRING, True)],
        ),
        (Call.ACCOUNT_INFO, []),
    ],
    ids=lambda value: value.name.lower() if isinstance(value, Call) else "",
)
def test_a_calls_arguments_travel_by_their_wire_types(call, arguments):
    assert [
        (argument.name, argument.type, argument.required)
        for argument in calls.CALLS[call].arguments
    ] == arguments


@pytest.mark.parametrize("flags", [0, 3, 4, -2])
def test_an_integer_tick_selection_travels_unchanged(flags):
    row = calls.CALLS[Call.COPY_TICKS_RANGE]
    arguments = {"symbol": "X", "date_from": 1, "date_to": 2, "flags": flags}
    count, body = calls.encode_arguments(row, arguments)

    assert calls.decode_arguments(row, binary.Request(1, row.call, count, body)) == arguments


@pytest.mark.parametrize(
    ("call", "shape", "layout"),
    [
        (Call.ACCOUNT_INFO, calls.Shape.STRUCT, "AccountInfo"),
        (Call.TERMINAL_INFO, calls.Shape.STRUCT, "TerminalInfo"),
        (Call.SYMBOL_INFO, calls.Shape.STRUCT, "SymbolInfo"),
        (Call.SYMBOLS_GET, calls.Shape.STRUCTS, "SymbolListing"),
        (Call.POSITIONS_GET, calls.Shape.STRUCTS, "TradePosition"),
        (Call.HISTORY_ORDERS_GET, calls.Shape.STRUCTS, "TradeOrder"),
        (Call.HISTORY_DEALS_GET, calls.Shape.STRUCTS, "TradeDeal"),
        (Call.HISTORY_DEALS_RECOVER, calls.Shape.STRUCTS, "TradeDeal"),
        (Call.SUBMIT, calls.Shape.COMMAND_RESULTS, None),
        (Call.CLOSE, calls.Shape.COMMAND_RESULTS, None),
        (Call.BRACKET, calls.Shape.COMMAND_RESULTS, None),
        (Call.MODIFY, calls.Shape.COMMAND_RESULTS, None),
        (Call.CANCEL, calls.Shape.COMMAND_RESULTS, None),
        (Call.OUTCOMES, calls.Shape.TRANSACTIONS, None),
        (Call.BRACKETS, calls.Shape.BRACKETS, None),
        (Call.SYMBOL_INFO_TICK, calls.Shape.TICK, None),
        (Call.COPY_TICKS_RANGE, calls.Shape.TICKS, None),
        (Call.COPY_RATES_RANGE, calls.Shape.RATES, None),
        (Call.RANGES, calls.Shape.RANGES, None),
        (Call.COMMISSION_SCHEDULE, calls.Shape.SCHEDULE, None),
        (Call.TRADING_SESSIONS, calls.Shape.SESSIONS, None),
    ],
    ids=lambda value: value.name.lower() if isinstance(value, Call) else "",
)
def test_a_calls_answer_has_the_shape_of_its_result(call, shape, layout):
    row = calls.CALLS[call]

    assert (row.shape, None if row.layout is None else row.layout.name) == (shape, layout)


def test_a_terminal_info_drops_the_member_no_mql5_property_backs_and_a_result_its_request():
    terminal = calls.CALLS[Call.TERMINAL_INFO].layout
    result = binary.TRADE_RESULT

    # Without tradeapi_disabled, which no MQL5 property backs, and community_balance, which the
    # terminal refuses without an MQL5 community login.
    assert terminal.fields == (
        "community_account",
        "community_connection",
        "connected",
        "dlls_allowed",
        "trade_allowed",
        "email_enabled",
        "ftp_enabled",
        "notifications_enabled",
        "mqid",
        "build",
        "maxbars",
        "codepage",
        "ping_last",
        "retransmission",
        "company",
        "name",
        "language",
        "path",
        "data_path",
        "commondata_path",
    )
    assert result.fields == (
        "retcode",
        "deal",
        "order",
        "volume",
        "price",
        "bid",
        "ask",
        "comment",
        "request_id",
        "retcode_external",
    )


@pytest.mark.parametrize(
    ("call", "arguments", "symbol"),
    [
        (Call.SYMBOL_INFO, {"symbol": "EURUSD.a"}, "EURUSD.a"),
        (
            Call.COPY_TICKS_RANGE,
            {"symbol": "XAUUSD", "date_from": 1, "date_to": 2, "flags": 1},
            "XAUUSD",
        ),
        (Call.CANCEL, {"symbol": "US500#", "magic": 1, "tickets": (9001,)}, "US500#"),
        (Call.POSITIONS_GET, {"symbol": "EURUSD"}, "EURUSD"),
        (Call.RANGES, {"symbol": "GBPUSD"}, "GBPUSD"),
        (Call.HISTORY_DEALS_RECOVER, {"position": 9001, "symbol": "AUDCAD"}, "AUDCAD"),
    ],
    ids=["read", "history", "command", "symbol-positions", "ranges", "recovery"],
)
def test_a_request_is_routed_by_its_calls_symbol(call, arguments, symbol):
    assert calls.routed_symbol(calls.CALLS[call], arguments) == symbol


# ── Arguments ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("call", "arguments"),
    [
        (Call.ACCOUNT_INFO, {}),
        (Call.SYMBOLS_GET, {"group": "*USD*"}),
        (Call.HISTORY_DEALS_GET, {"date_from": 1_752_570_000, "date_to": 1_752_573_600}),
        (Call.HISTORY_ORDERS_GET, {"position": 9001}),
        (Call.POSITIONS_GET, {"ticket": 2**62}),
        (
            Call.COPY_RATES_RANGE,
            {"symbol": "EURUSD", "timeframe": 16385, "date_from": 0, "date_to": 1_752_570_000},
        ),
        (
            Call.SUBMIT,
            {
                "symbol": "EURUSD",
                "magic": 2**62,
                "comment": "c0ffee",
                "side": CommandSide.SELL,
                "kind": CommandKind.STOP_LIMIT,
                "volume": 0.1,
                "price": 1.0712,
                "trigger": 1.0725,
                "expiry": 1_760_000_000,
                "deviation": 20,
            },
        ),
        (
            Call.BRACKET,
            {
                "symbol": "EURUSD",
                "magic": 1,
                "position": 9001,
                "slot": CommandSlot.TP,
                "generation": 2,
                "sl": 1.07,
                "tp": 0.0,
                "expected_sl": 1.07,
                "expected_tp": 1.1,
                "kind": BracketKind.CLEAR,
                "volume": 0.0,
            },
        ),
        (Call.BRACKETS, {"symbol": "EURUSD"}),
        (Call.CANCEL, {"symbol": "EURUSD", "magic": 1, "tickets": (1, 2**64 - 1)}),
        (Call.OUTCOMES, {"symbol": "EURUSD", "request_ids": (1, 2, 4_294_967_295)}),
        (Call.COMMISSION_SCHEDULE, {"symbol": "ünïcødé"}),
    ],
    ids=lambda value: value.name.lower() if isinstance(value, Call) else "",
)
def test_a_calls_arguments_round_trip(call, arguments):
    row = calls.CALLS[call]
    count, body = calls.encode_arguments(row, arguments)

    assert calls.decode_arguments(row, binary.Request(1, call, count, body)) == arguments


@pytest.mark.parametrize(
    ("call", "arguments", "message"),
    [
        (Call.SYMBOL_INFO, {}, "symbol_info: missing argument: symbol"),
        (Call.SYMBOL_INFO, {"symbol": "X", "group": "*"}, "symbol_info: unknown argument: group"),
        (Call.HISTORY_DEALS_GET, {"date_from": 1}, "history_deals_get: the arguments name none"),
        (Call.SYMBOL_INFO, {"symbol": 7}, "symbol_info.symbol: 7 is not a string"),
        (Call.POSITIONS_GET, {"ticket": True}, "positions_get.ticket: True is not an integer"),
        (
            Call.CANCEL,
            {"symbol": "X", "magic": 1, "tickets": (-1,)},
            "cancel.tickets: \\(-1,\\) are not uint64",
        ),
        (
            Call.BRACKET,
            {
                "symbol": "X",
                "magic": 1,
                "position": 1,
                "slot": 0,
                "generation": 1,
                "sl": 1,
                "tp": 0.0,
                "expected_sl": 0.0,
                "expected_tp": 0.0,
                "kind": BracketKind.SET,
                "volume": 0.0,
            },
            "bracket.sl: 1 is not a float",
        ),
        (Call.OUTCOMES, {"symbol": "X", "request_ids": (-1,)}, "outcomes.request_ids: \\(-1,\\)"),
    ],
    ids=[
        "missing",
        "unknown",
        "no-form",
        "string",
        "integer",
        "negative-ticket",
        "integer-level",
        "negative-id",
    ],
)
def test_arguments_a_call_does_not_take_are_refused_before_they_are_sent(call, arguments, message):
    with pytest.raises(ValueError, match=message):
        calls.encode_arguments(calls.CALLS[call], arguments)


def test_arguments_out_of_their_calls_order_are_refused_on_arrival():
    row = calls.CALLS[Call.COPY_TICKS_RANGE]
    writer = Writer()
    writer.u8(1)
    writer.i64(1)
    writer.u8(0)
    writer.string("EURUSD")

    with pytest.raises(CodecError, match="index 0 is out of order"):
        calls.decode_arguments(row, binary.Request(1, Call.COPY_TICKS_RANGE, 2, writer.payload()))


def test_no_command_names_a_position_ticket_nor_carries_a_venue_request():
    """A command names a pending order by its ticket and a position by its identifier; only the
    connector's own argument types travel, never an MqlTradeRequest."""
    for call in COMMAND_CALLS:
        row = calls.CALLS[call]
        names = {argument.name for argument in row.arguments}
        assert names.isdisjoint({"request", "position_ticket", "order", "position_by"})
        assert {argument.type for argument in row.arguments} <= {
            ArgType.INTEGER,
            ArgType.STRING,
            ArgType.EPOCH,
            ArgType.DOUBLE,
            ArgType.TICKETS,
        }
    assert "ticket" in {argument.name for argument in calls.CALLS[Call.MODIFY].arguments}
    assert "tickets" in {argument.name for argument in calls.CALLS[Call.CANCEL].arguments}


def test_an_intents_side_kind_and_slot_arrive_as_their_members():
    row = calls.CALLS[Call.MODIFY]
    count, body = calls.encode_arguments(
        row,
        {
            "symbol": "EURUSD",
            "magic": 1,
            "ticket": 9001,
            "kind": 2,
            "price": 0.0,
            "trigger": 1.09,
            "expiry": 0,
        },
    )

    decoded = calls.decode_arguments(row, binary.Request(1, Call.MODIFY, count, body))

    assert decoded["kind"] is CommandKind.STOP


def test_a_brackets_kind_arrives_as_its_member_and_one_no_member_has_is_refused():
    row = calls.CALLS[Call.BRACKET]
    intent = {
        "symbol": "EURUSD",
        "magic": 1,
        "position": 9001,
        "slot": 0,
        "generation": 1,
        "sl": 1.07,
        "tp": 0.0,
        "expected_sl": 0.0,
        "expected_tp": 0.0,
        "volume": 0.0,
    }
    amend = calls.encode_arguments(row, intent | {"kind": 2})
    unknown = calls.encode_arguments(row, intent | {"kind": 4})

    decoded = calls.decode_arguments(row, binary.Request(1, Call.BRACKET, *amend))

    assert [(kind.name, kind.value) for kind in BracketKind] == [
        ("SET", 1),
        ("AMEND", 2),
        ("CLEAR", 3),
    ]
    assert decoded["kind"] is BracketKind.AMEND
    with pytest.raises(CodecError, match="kind 4 is not a BracketKind"):
        calls.decode_arguments(row, binary.Request(1, Call.BRACKET, *unknown))


def test_an_intent_naming_a_kind_no_member_has_is_refused_on_arrival():
    row = calls.CALLS[Call.MODIFY]
    count, body = calls.encode_arguments(
        row,
        {
            "symbol": "EURUSD",
            "magic": 1,
            "ticket": 9001,
            "kind": 9,
            "price": 0.0,
            "trigger": 0.0,
            "expiry": 0,
        },
    )

    with pytest.raises(CodecError, match="kind 9 is not a CommandKind"):
        calls.decode_arguments(row, binary.Request(1, Call.MODIFY, count, body))


# ── Results ───────────────────────────────────────────────────────────────────


def _answer(call, value, *, part=0, last=True):
    if call in (Call.COPY_RATES_RANGE, Call.COPY_TICKS_RANGE):
        value = HistoryRows(value, 0)
    count, body = calls.write_result(calls.CALLS[call], value)
    return binary.Answer(1, part, last, 0, count, body)


def test_a_struct_result_round_trips_and_comes_back_as_its_record_type():
    row = calls.CALLS[Call.ACCOUNT_INFO]
    account = zeroed(
        row.layout,
        login=12345678,
        trade_allowed=True,
        balance=10_000.0,
        name="Test",
        currency="USD",
    )

    value = calls.read_hub_result(row, _answer(Call.ACCOUNT_INFO, account))
    record = calls.typed(row, calls.joined(row, [value]))

    assert value == account
    assert type(record).__name__ == "AccountInfo"
    assert (record.trade_allowed, record.trade_expert, record.currency) == (True, False, "USD")


def test_struct_rows_in_parts_join_in_order():
    row = calls.CALLS[Call.POSITIONS_GET]
    first = zeroed(row.layout)
    parts = [
        calls.read_hub_result(
            row, _answer(Call.POSITIONS_GET, [first | {"ticket": 1}], last=False)
        ),
        calls.read_hub_result(row, _answer(Call.POSITIONS_GET, [first | {"ticket": 2}], part=1)),
    ]

    records = calls.typed(row, calls.joined(row, parts))

    assert [record.ticket for record in records] == [1, 2]


def outcome(
    request_id: int, retcode=mirror.TRADE_RETCODE_INVALID_EXPIRATION
) -> binary.TradeTransaction:
    """A REQUEST transaction as the execution EA's outcome ring holds it."""
    return binary.TradeTransaction(
        zeroed(binary.TRADE_TRANSACTION, type=TransactionType.REQUEST),
        zeroed(
            binary.TRADE_REQUEST,
            action=mirror.TRADE_ACTION_PENDING,
            symbol="EURUSD",
            volume=0.01,
            expiration=60,
        ),
        zeroed(binary.TRADE_RESULT, retcode=retcode, request_id=request_id, comment="expiration"),
        zeroed(binary.BRACKET_RECORD),
    )


def test_outcomes_travel_as_the_transactions_they_hold_and_join_across_parts():
    row = calls.CALLS[Call.OUTCOMES]
    parts = [
        calls.read_hub_result(row, _answer(Call.OUTCOMES, [outcome(1)], last=False)),
        calls.read_hub_result(row, _answer(Call.OUTCOMES, [outcome(2), outcome(3)], part=1)),
        calls.read_hub_result(row, _answer(Call.OUTCOMES, [], part=2)),
    ]

    held = calls.typed(row, calls.joined(row, parts))

    assert held == (outcome(1), outcome(2), outcome(3))


def test_an_eas_outcomes_are_read_as_the_three_structs_of_each_transaction_back_to_back():
    row = calls.CALLS[Call.OUTCOMES]
    writer = Writer()
    for request_id in (7, 9):
        binary.write_record(writer, binary.TRADE_TRANSACTION, outcome(request_id).transaction)
        binary.write_record(writer, binary.TRADE_REQUEST, outcome(request_id).request)
        binary.write_record(writer, binary.TRADE_RESULT, outcome(request_id).result)
        binary.write_record(writer, binary.BRACKET_RECORD, outcome(request_id).record)

    held = calls.read_ea_result(row, binary.Answer(1, 0, True, 0, 2, writer.payload()))

    assert held == [outcome(7), outcome(9)]


def test_an_outcome_carries_the_eas_record_of_its_request_and_zeros_where_it_holds_none():
    row = calls.CALLS[Call.OUTCOMES]
    record = {"position": 9001, "slot": 1, "generation": 3, "kind": 2, "volume": 0.07}
    recorded = binary.TradeTransaction(
        outcome(7).transaction, outcome(7).request, outcome(7).result, record
    )

    answer = _answer(Call.OUTCOMES, [recorded, outcome(9)])

    read = calls.typed(row, calls.joined(row, [calls.read_hub_result(row, answer)]))

    assert read == (recorded, outcome(9))
    assert read[1].record == zeroed(binary.BRACKET_RECORD)


def holding(identifier: int, *entries) -> dict:
    """A position of the execution EA's brackets read, with its standing bracket requests."""
    return {
        "position": zeroed(
            binary.BRACKET_POSITION,
            identifier=identifier,
            ticket=identifier + 1,
            magic=2**62,
            volume=0.1,
            sl=1.07,
            tp=1.1,
            time_update_msc=1_760_000_000_123,
        ),
        "entries": tuple(entries),
    }


def bracket_entry(request_id: int, **fields) -> dict:
    return zeroed(binary.BRACKET_ENTRY, request_id=request_id, **fields)


def test_the_brackets_read_carries_each_position_with_its_standing_requests_across_parts():
    row = calls.CALLS[Call.BRACKETS]
    first = holding(
        9001,
        bracket_entry(41, slot=0, generation=2, kind=1, sl=1.072, tp=1.1, age_ms=12),
        bracket_entry(42, slot=1, generation=1, kind=3, sl=1.072, tp=0.0, age_ms=3),
    )
    second = holding(9002)
    parts = [
        calls.read_hub_result(row, binary.Answer(1, 0, False, 0, *_brackets([first]))),
        calls.read_hub_result(row, binary.Answer(1, 1, True, 0, *_brackets([second]))),
    ]

    held = calls.typed(row, calls.joined(row, parts))

    assert [(position.identifier, position.tp) for position in held] == [(9001, 1.1), (9002, 1.1)]
    assert [(entry.request_id, entry.slot, entry.generation) for entry in held[0].entries] == [
        (41, 0, 2),
        (42, 1, 1),
    ]
    assert held[0].entries[1].kind == BracketKind.CLEAR
    assert held[1].entries == ()


def test_an_eas_brackets_answer_is_read_as_each_position_then_its_entries_on_the_brokers_clock():
    row = calls.CALLS[Call.BRACKETS]
    value = [holding(9001, bracket_entry(41, slot=1, generation=1, kind=1, tp=1.1))]
    count, body = _brackets(value)

    read = calls.read_ea_result(row, binary.Answer(1, 0, True, 0, count, body))

    assert read == value
    assert binary.BRACKET_POSITION.epochs == {"time_update_msc": mirror.EpochUnit.MILLISECONDS}


def _brackets(value) -> tuple[int, bytes]:
    return calls.write_result(calls.CALLS[Call.BRACKETS], value)


def command_result(order: int, retcode=mirror.TRADE_RETCODE_PLACED, error=0):
    """A cancel's row as the execution EA answers it: the remove it sent and MT5's result."""
    return binary.CommandResult(
        zeroed(
            binary.TRADE_REQUEST, action=mirror.TRADE_ACTION_REMOVE, symbol="EURUSD", order=order
        ),
        zeroed(binary.TRADE_RESULT, retcode=retcode, request_id=order + 1),
        error,
    )


def test_a_commands_rows_round_trip_and_join_across_parts_in_order():
    row = calls.CALLS[Call.CANCEL]
    parts = [
        calls.read_hub_result(row, _answer(Call.CANCEL, [command_result(1)], last=False)),
        calls.read_hub_result(
            row,
            _answer(Call.CANCEL, [command_result(2, retcode=0, error=4754)], part=1),
        ),
    ]

    rows = calls.typed(row, calls.joined(row, parts))

    assert rows == (command_result(1), command_result(2, retcode=0, error=4754))


def test_an_eas_command_rows_are_the_request_the_result_and_the_error_back_to_back():
    row = calls.CALLS[Call.SUBMIT]
    writer = Writer()
    for order in (5, 6):
        binary.write_record(writer, binary.TRADE_REQUEST, command_result(order).request)
        binary.write_record(writer, binary.TRADE_RESULT, command_result(order).result)
        writer.i32(4756)

    held = calls.read_ea_result(row, binary.Answer(1, 0, True, 0, 2, writer.payload()))

    assert held == [
        binary.CommandResult(command_result(5).request, command_result(5).result, 4756),
        binary.CommandResult(command_result(6).request, command_result(6).result, 4756),
    ]


def test_tick_rows_in_parts_join_into_one_array():
    row = calls.CALLS[Call.COPY_TICKS_RANGE]
    parts = [
        calls.read_hub_result(row, _answer(Call.COPY_TICKS_RANGE, ticks(1_000, 2_000))),
        calls.read_hub_result(row, _answer(Call.COPY_TICKS_RANGE, ticks(3_000))),
    ]

    joined = calls.joined(row, parts).rows

    assert joined.dtype == _TICKS
    assert joined["time_msc"].tolist() == [1_000, 2_000, 3_000]


def test_bars_reach_a_consumer_with_their_close():
    row = calls.CALLS[Call.COPY_RATES_RANGE]
    bars = np.array([(60, 1.0, 1.1, 0.9, 1.05, 3, 1, 0, 120)], dtype=_BARS)

    value = calls.read_hub_result(row, _answer(Call.COPY_RATES_RANGE, bars)).rows

    assert value.dtype == _BARS
    assert value[["time", "time_close"]].tolist() == [(60, 120)]


@pytest.mark.parametrize(
    ("call", "value"),
    [
        (
            Call.RANGES,
            calls.Ranges(
                100_000,
                {
                    Series.M1: calls.SeriesRange(1_700_000_000, 1_752_570_000, 2),
                    Series.TICKS: calls.SeriesRange(1_600_000_000, 1_752_570_001, 1),
                },
            ),
        ),
        (Call.RANGES, calls.Ranges(100_000_000, {})),
        (Call.COMMISSION_SCHEDULE, {"ret": 0, "last_error": 0, "rules": []}),
        (
            Call.TRADING_SESSIONS,
            {"quote": [[] for _ in range(7)], "trade": [[[0, 0]]] * 7, "last_error": 0},
        ),
    ],
    ids=["ranges", "no-floors", "schedule", "sessions"],
)
def test_a_single_record_result_round_trips(call, value):
    row = calls.CALLS[call]

    assert calls.joined(row, [calls.read_hub_result(row, _answer(call, value))]) == value


def test_a_single_record_result_in_two_parts_is_refused():
    row = calls.CALLS[Call.ACCOUNT_INFO]
    account = zeroed(row.layout)

    with pytest.raises(CodecError, match="account_info: a struct answer in 2 parts"):
        calls.joined(row, [account, account])


def test_a_struct_result_of_two_records_is_refused():
    row = calls.CALLS[Call.ACCOUNT_INFO]
    count, body = calls.write_result(row, zeroed(row.layout))

    with pytest.raises(CodecError, match="account_info: 2 records where a struct is one"):
        calls.read_hub_result(row, binary.Answer(1, 0, True, 0, 2, body + body))


# ── An EA's history answer ────────────────────────────────────────────────────


@pytest.mark.parametrize("last", [True, False], ids=["last", "before-the-last"])
def test_a_part_of_an_eas_history_read_preserves_rows_and_rejects_trailing_bytes(last):
    row = calls.CALLS[Call.COPY_TICKS_RANGE]
    rows = ticks(5_000)

    prefix = struct.pack("<qqI", 2_000_000_000, 5999, 0)
    held = calls.read_ea_result(row, binary.Answer(1, 0, last, 0, 1, prefix + rows.tobytes())).rows

    assert held["time_msc"].tolist() == [5_000]
    with pytest.raises(CodecError, match="1 bytes past the end"):
        calls.read_ea_result(
            row, binary.Answer(1, 0, last, 0, 1, prefix + rows.tobytes() + b"\x00")
        )


def _ea_ranges(
    maxbars: int, floors: list[tuple[int, int]], *, last=True, first_tick=0
) -> binary.Answer:
    """An EA's MaxBars, first real tick and each floor by its timeframe."""
    writer = Writer()
    writer.i64(maxbars)
    writer.i64(first_tick)
    for timeframe, floor in floors:
        writer.i32(timeframe)
        writer.i64(floor)
    return binary.Answer(1, 0, last, 0, len(floors), writer.payload())


def test_an_eas_ranges_answer_is_its_maxbars_and_each_series_floor_on_the_brokers_clock():
    row = calls.CALLS[Call.RANGES]
    floors = [(mirror.TIMEFRAME_M1, 1_500_000_000), (TICK_TIMEFRAME, 1_500_000_030)]

    held = calls.read_ea_result(row, _ea_ranges(100_000, floors))

    assert held == calls.MeasuredFloors(
        100_000, {Series.M1: 1_500_000_000, Series.TICKS: 1_500_000_030}
    )


def test_an_eas_ranges_answer_carries_the_first_real_tick_after_maxbars():
    row = calls.CALLS[Call.RANGES]
    held = calls.read_ea_result(
        row, _ea_ranges(100_000, [(TICK_TIMEFRAME, 1_500_000_000)], first_tick=1_600_000_000)
    )

    assert held.first_tick == 1_600_000_000
    assert held.floors == {Series.TICKS: 1_500_000_000}


def test_ranges_carry_the_first_real_tick_beside_available_floors():
    row = calls.CALLS[Call.RANGES]
    value = calls.Ranges(
        100_000,
        {Series.TICKS: calls.SeriesRange(1_500_000_000, 1_752_570_000, 1)},
        first_tick=1_600_000_000,
    )

    assert calls.read_hub_result(row, _answer(Call.RANGES, value)) == value


@pytest.mark.parametrize(
    ("floors", "message"),
    [
        ([(mirror.TIMEFRAME_MN1, 1)], f"result offset 16: timeframe {mirror.TIMEFRAME_MN1} has no"),
        (
            [(mirror.TIMEFRAME_H1, 1), (mirror.TIMEFRAME_H1, 2)],
            f"result offset 28: timeframe {mirror.TIMEFRAME_H1} is repeated",
        ),
    ],
    ids=["unserved", "repeated"],
)
def test_an_eas_ranges_answer_naming_a_timeframe_no_series_serves_or_one_twice_is_refused(
    floors, message
):
    with pytest.raises(CodecError, match=f"^{message}"):
        calls.read_ea_result(calls.CALLS[Call.RANGES], _ea_ranges(100_000, floors))


def test_an_eas_ranges_answer_in_a_part_before_its_last_is_refused():
    with pytest.raises(CodecError, match="ranges: a ranges answer in a part before its last"):
        calls.read_ea_result(calls.CALLS[Call.RANGES], _ea_ranges(1, [], last=False))


def test_an_eas_single_record_result_in_a_part_before_its_last_is_refused():
    row = calls.CALLS[Call.ACCOUNT_INFO]
    count, body = calls.write_result(row, zeroed(row.layout))

    with pytest.raises(CodecError, match="account_info: a struct answer in a part before its last"):
        calls.read_ea_result(row, binary.Answer(1, 0, False, 0, count, body))
