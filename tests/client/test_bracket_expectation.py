"""A bracket intent states the stop and target its position is expected to hold, read from NT's
cache; the execution EA sends it only while the position overlaid by its own requests not yet shown
holds that pair, and returns its record of the request with the venue's verdict."""

import pytest
from exec_harness import build, instrument
from nautilus_trader.common.enums import LogLevel
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from test_execution_exits import (
    POSITION,
    build_client,
    cancel_command,
    connected,
    holding,
    in_flight,
    long_position,
    modify_command,
    one_report,
    sent_requests,
    sltp,
    stop,
    submit,
    submit_command,
    target,
)

from mt5connector.wire import calls, mirror
from mt5connector.wire.push_wire import BracketKind, CommandSlot

REQUOTE = "TRADE_RETCODE_REQUOTE: Requote"


def intents(h) -> list[dict]:
    return [arguments for call, arguments in h.push.commands() if call is calls.Call.BRACKET]


def expectation(intent: dict) -> tuple:
    return (intent["expected_sl"], intent["expected_tp"], intent["sl"], intent["tp"])


def at(h, sl=0.0, tp=0.0):
    """The venue holding position 8133477 at the pair."""
    h.venue.positions_get.side_effect = holding(long_position(sl=sl, tp=tp))


def standing(h, order, ticket, position=POSITION):
    return h.place(order, ticket=ticket, position=position)


def rejected(h) -> list[tuple]:
    return [
        (type(event).__name__, event.reason)
        for event in h.events
        if type(event).__name__ in ("OrderRejected", "OrderModifyRejected", "OrderCancelRejected")
    ]


async def test_the_ordinary_entrys_stop_and_target_are_both_sent_and_neither_rejected(exec_venue):
    h = await connected(exec_venue)
    at(h)

    await in_flight(h, submit_command(h, stop(h)), submit_command(h, target(h)))

    first, second = intents(h)
    assert len(sent_requests(h)) == 2
    assert (first["kind"], first["volume"], expectation(first)) == (
        BracketKind.SET,
        0.0,
        (0.0, 0.0, 1.08, 0.0),
    )
    assert (second["kind"], second["volume"], expectation(second)) == (
        BracketKind.SET,
        0.0,
        (1.08, 0.0, 1.08, 1.1),
    )
    assert rejected(h) == []


@pytest.mark.parametrize("order", [(1, 2), (2, 1)], ids=["stop-first", "target-first"])
async def test_the_entrys_verdicts_in_either_order_accept_both_exits_under_their_ids(
    exec_venue, order
):
    h = await connected(exec_venue)
    at(h)
    stop_order, target_order = stop(h), target(h)
    await in_flight(h, submit_command(h, stop_order), submit_command(h, target_order))

    for request_id in order:
        await h.verdict(request_id=request_id)
    held = await h.push.request(calls.Call.BRACKETS, symbol="EURUSD")

    accepted = {
        event.client_order_id: event.venue_order_id
        for event in h.events
        if type(event).__name__ == "OrderAccepted"
    }
    assert accepted == {
        stop_order.client_order_id: VenueOrderId(f"{POSITION}-SL-1"),
        target_order.client_order_id: VenueOrderId(f"{POSITION}-TP-1"),
    }
    assert [(position.sl, position.tp) for position in held.result] == [(1.08, 1.1)]


@pytest.mark.parametrize("read_back", [True, False], ids=["read-back", "never-shown"])
async def test_requests_the_position_shows_leave_the_comparison_with_those_sent_before(
    exec_venue, read_back
):
    h = await connected(exec_venue)
    at(h)
    stop_order, target_order = stop(h), target(h)
    await in_flight(h, submit_command(h, stop_order), submit_command(h, target_order))
    if read_back:
        at(h, sl=1.08, tp=1.1)
        await one_report(h, stop_order)
    # The target cleared at the venue by hand, and NT learning it.
    at(h, sl=1.08)
    target_order.apply(TestEventStubs.order_rejected(target_order))
    h.cache.update_order(target_order)

    moved = stop(h, trigger="1.08100")
    await submit(h, moved)

    assert expectation(intents(h)[2])[:2] == (1.08, 0.0)
    assert (moved.status == OrderStatus.SUBMITTED, len(sent_requests(h))) == (
        read_back,
        2 + read_back,
    )


async def test_a_stop_the_server_refuses_leaves_the_comparison_and_its_target_stays(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order, target_order = stop(h), target(h)
    await in_flight(h, submit_command(h, stop_order), submit_command(h, target_order))

    await h.verdict(mirror.TRADE_RETCODE_INVALID_STOPS, request_id=1, comment="Invalid stops")
    # Expects the refused stop's slot empty and the target in flight: the target's request still
    # stands at the EA with the stop it set.
    await submit(h, stop(h, trigger="1.07900"))

    assert stop_order.status == OrderStatus.REJECTED
    assert expectation(intents(h)[2])[:2] == (0.0, 1.1)
    assert rejected(h) == [
        ("OrderRejected", "TRADE_RETCODE_INVALID_STOPS: Invalid stops"),
        ("OrderRejected", REQUOTE),
    ]


@pytest.mark.parametrize(
    ("seconds", "held_sent", "stop_sent"),
    [(1.0, False, True), (5.1, True, False)],
    ids=["within-five-seconds", "after-five-seconds"],
)
async def test_an_unanswered_request_leaves_the_comparison_after_five_seconds(
    exec_venue, seconds, held_sent, stop_sent
):
    h = await connected(exec_venue)
    at(h)
    stop_order = stop(h)
    await submit(h, stop_order)
    h.advance(seconds)

    # One target expecting the stop in flight, one expecting the position as it is.
    await submit(h, target(h))
    stop_order.apply(TestEventStubs.order_rejected(stop_order))
    h.cache.update_order(stop_order)
    await submit(h, target(h, price="1.10100"))

    sent = [sltp(request)[2:] for request in sent_requests(h)[1:]]
    assert ((1.08, 1.1) in sent, (0.0, 1.101) in sent) == (stop_sent, held_sent)


async def test_what_the_cache_counts_as_standing_in_each_slot(exec_venue):
    h = build_client(exec_venue)
    displaced = standing(h, stop(h, trigger="1.07000"), f"{POSITION}-SL-1")
    canceling = standing(h, target(h, price="1.10000"), f"{POSITION}-TP-1")
    canceling.apply(TestEventStubs.order_pending_cancel(canceling))
    h.cache.update_order(canceling)
    await h.connect()

    await submit(h, stop(h, trigger="1.07500"))
    h.cache.add_order(target(h, price="1.11000"))

    assert expectation(intents(h)[0]) == (1.07, 0.0, 1.075, 0.0)
    assert displaced.status == OrderStatus.ACCEPTED


async def test_a_request_during_a_target_amend_expects_the_cached_price_and_is_retried(
    exec_venue,
):
    h = build_client(exec_venue)
    standing(h, stop(h, trigger="1.08000"), f"{POSITION}-SL-1")
    target_order = standing(h, target(h, price="1.10000"), f"{POSITION}-TP-1")
    await h.connect()
    at(h, sl=1.08, tp=1.1)

    refused = stop(h, trigger="1.08500")
    await in_flight(
        h,
        modify_command(target_order, price=Price.from_str("1.10500")),
        submit_command(h, refused),
    )
    assert refused.status == OrderStatus.REJECTED
    await h.verdict(request_id=1)
    await submit(h, stop(h, trigger="1.08500"))

    assert (target_order.status, target_order.price) == (
        OrderStatus.ACCEPTED,
        Price.from_str("1.10500"),
    )
    assert [expectation(intent) for intent in intents(h)] == [
        (1.08, 1.1, 1.08, 1.105),
        (1.08, 1.1, 1.085, 1.1),
        (1.08, 1.105, 1.085, 1.105),
    ]
    assert [sltp(request)[2:] for request in sent_requests(h)] == [(1.08, 1.105), (1.085, 1.105)]


@pytest.mark.parametrize("kind", ["placement", "amend", "clear"])
async def test_a_stated_requote_rejects_each_command_as_its_kind(exec_venue, kind):
    h = build_client(exec_venue)
    stop_order = standing(h, stop(h, trigger="1.08000"), f"{POSITION}-SL-1")
    await h.connect()
    at(h, sl=1.07)

    if kind == "placement":
        await submit(h, target(h))
    elif kind == "amend":
        await h.client._modify_order(
            modify_command(stop_order, trigger_price=Price.from_str("1.08300"))
        )
    else:
        await h.client._cancel_order(cancel_command(stop_order))

    if kind == "placement":
        assert rejected(h) == [("OrderRejected", REQUOTE)]
    elif kind == "amend":
        assert rejected(h) == [("OrderModifyRejected", REQUOTE)]
        assert (stop_order.status, stop_order.trigger_price) == (
            OrderStatus.ACCEPTED,
            Price.from_str("1.08000"),
        )
    else:
        assert rejected(h) == [("OrderCancelRejected", REQUOTE)]
        assert stop_order.is_open
    assert sent_requests(h) == []


async def test_a_verdict_the_ea_holds_no_record_of_emits_nothing_and_is_logged(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order = stop(h)
    await submit(h, stop_order)
    h.ea_restart()

    await h.verdict()

    assert h.names() == ["OrderSubmitted"]
    assert stop_order.status == OrderStatus.SUBMITTED
    assert len([line for line in h.logged(LogLevel.INFO) if "no record at the EA" in line]) == 1


async def test_an_amends_verdict_updates_the_exit_to_the_quantity_the_ea_recorded(exec_venue):
    h = build_client(exec_venue)
    stop_order = standing(h, stop(h, trigger="1.08000"), f"{POSITION}-SL-1")
    await h.connect()
    at(h, sl=1.08)

    await h.client._modify_order(modify_command(stop_order, quantity=Quantity.from_str("0.007")))
    await h.verdict(mirror.TRADE_RETCODE_NO_CHANGES, comment="No changes")

    (intent,) = intents(h)
    (updated,) = [event for event in h.events if type(event).__name__ == "OrderUpdated"]
    assert (intent["kind"], intent["volume"], expectation(intent)) == (
        BracketKind.AMEND,
        0.007,
        (1.08, 0.0, 1.08, 0.0),
    )
    assert (updated.quantity, updated.trigger_price) == (
        Quantity.from_str("0.007"),
        Price.from_str("1.08000"),
    )


async def test_a_placements_verdict_cancels_every_exit_it_displaced_the_reported_one_too(
    exec_venue,
):
    h = build_client(exec_venue)
    reported = h.limit(price="1.09900", reduce_only=True, side=target(h).side)
    h.place(reported, ticket=f"{POSITION}-TP-0")
    standing(h, target(h, price="1.10000"), f"{POSITION}-TP-1")
    await h.connect()
    at(h, tp=1.1)

    moved = target(h, price="1.10500")
    await submit(h, moved)
    await h.verdict()

    assert expectation(intents(h)[0]) == (0.0, 1.1, 0.0, 1.105)
    assert [
        (type(event).__name__, event.venue_order_id)
        for event in h.events
        if type(event).__name__ in ("OrderAccepted", "OrderCanceled")
    ] == [
        ("OrderAccepted", VenueOrderId(f"{POSITION}-TP-2")),
        ("OrderCanceled", VenueOrderId(f"{POSITION}-TP-0")),
        ("OrderCanceled", VenueOrderId(f"{POSITION}-TP-1")),
    ]


async def test_a_cancel_of_the_order_nt_created_from_a_report_clears_its_slot(exec_venue):
    h = build_client(exec_venue)
    standing(h, stop(h, trigger="1.08500"), f"{POSITION}-SL-1")
    reported = h.limit(price="1.10000", reduce_only=True, side=stop(h).side)
    h.place(reported, ticket=f"{POSITION}-TP-0")
    await h.connect()
    at(h, sl=1.085, tp=1.1)

    await h.client._cancel_order(cancel_command(reported))
    await h.verdict()

    (intent,) = intents(h)
    assert (intent["slot"], intent["generation"], intent["kind"]) == (
        CommandSlot.TP,
        0,
        BracketKind.CLEAR,
    )
    assert expectation(intent) == (1.085, 1.1, 1.085, 0.0)
    assert [(type(event).__name__, event.client_order_id) for event in h.events] == [
        ("OrderCanceled", reported.client_order_id)
    ]


async def test_a_restarted_or_reconnected_client_states_the_pairs_the_cache_holds(exec_venue):
    h = build_client(exec_venue)
    standing(h, stop(h, trigger="1.08000"), f"{POSITION}-SL-1")
    await h.connect()
    at(h, sl=1.08)
    await submit(h, target(h))
    before = intents(h)
    await h.client._disconnect()
    await h.connect()
    await submit(h, target(h, price="1.10100"))
    restarted = build(exec_venue, instruments=[instrument(lot_step="0.001")], cache=h.cache)
    restarted.factory.set_client_order_id_count(len(h.cache.orders()))
    await restarted.connect()
    at(restarted, sl=1.08)

    await submit(restarted, target(restarted, price="1.10200"))

    assert [expectation(intent)[:2] for intent in before + intents(h) + intents(restarted)] == [
        (1.08, 0.0),
        (1.08, 1.1),
        (1.08, 1.101),
    ]


async def test_after_an_ea_restart_the_target_falls_back_to_the_position_read(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order = stop(h)
    await submit(h, stop_order)
    h.ea_restart()

    await submit(h, target(h))
    at(h, sl=1.08)
    await submit(h, target(h, price="1.10100"))

    assert stop_order.status == OrderStatus.SUBMITTED
    assert [expectation(intent)[:2] for intent in intents(h)] == [
        (0.0, 0.0),
        (1.08, 0.0),
        (1.08, 0.0),
    ]
    assert rejected(h) == [("OrderRejected", REQUOTE)]
    assert [sltp(request)[2:] for request in sent_requests(h)] == [(1.08, 0.0), (1.08, 1.101)]


@pytest.mark.parametrize("kind", ["amend", "clear"])
async def test_a_late_successful_verdict_for_an_exit_nt_closed_emits_nothing(exec_venue, kind):
    h = build_client(exec_venue)
    order = standing(h, stop(h), f"{POSITION}-SL-1")
    await h.connect()
    at(h, sl=1.08)
    if kind == "amend":
        await h.client._modify_order(modify_command(order, trigger_price=Price.from_str("1.08300")))
    else:
        await h.client._cancel_order(cancel_command(order))
    # NT closing the exit, by its reconciliation, before the verdict arrives.
    order.apply(TestEventStubs.order_canceled(order))
    h.cache.update_order(order)
    h.ledger.clear()

    await h.verdict()

    assert h.events == []


async def test_a_verdict_after_the_position_shows_its_request_still_accepts_the_exit(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order = stop(h)
    await submit(h, stop_order)
    at(h, sl=1.08)
    await one_report(h, stop_order)

    await h.verdict()

    assert stop_order.status == OrderStatus.ACCEPTED
    assert stop_order.venue_order_id == VenueOrderId(f"{POSITION}-SL-1")


async def test_a_verdict_arriving_after_five_seconds_finds_no_record_at_the_ea(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order = stop(h)
    await submit(h, stop_order)
    h.advance(5.1)

    await h.verdict()

    assert h.names() == ["OrderSubmitted"]
    assert stop_order.status == OrderStatus.SUBMITTED


async def test_a_request_the_server_refused_leaves_the_comparison(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order = stop(h)
    await submit(h, stop_order)
    await h.verdict(mirror.TRADE_RETCODE_INVALID_STOPS, comment="Invalid stops")

    # Expects the refused stop's slot empty, as the position still is.
    await submit(h, target(h))

    assert stop_order.status == OrderStatus.REJECTED
    assert expectation(intents(h)[1]) == (0.0, 0.0, 0.0, 1.1)
    assert [sltp(request)[2:] for request in sent_requests(h)] == [(1.08, 0.0), (0.0, 1.1)]
