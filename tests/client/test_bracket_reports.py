"""A bracket exit is reported in every state: nothing yet while the execution EA holds its request
unread by the position, then from the position; and a level no exit of NT's explains is reported as
an order NT does not know."""

import pytest
from nautilus_trader.model.enums import OrderSide, OrderStatus, OrderType, TimeInForce
from nautilus_trader.model.identifiers import PositionId, VenueOrderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from test_execution_exits import (
    POSITION,
    bracket_deal,
    build_client,
    connected,
    execution_order,
    exit_reports,
    history,
    holding,
    long_position,
    modify_command,
    occupied,
    one_report,
    opening_deal,
    order_history,
    order_reports,
    stop,
    submit,
    target,
    turn,
)

from mt5connector.wire import mirror


def at(h, **fields):
    h.venue.positions_get.side_effect = holding(long_position(**({"sl": 0.0, "tp": 0.0} | fields)))


async def submitted_stop(exec_venue):
    """A client whose stop at 1.08 was sent for position 8133477 and not answered."""
    h = await connected(exec_venue)
    at(h)
    order = stop(h)
    await submit(h, order)
    return h, order


async def test_an_exit_whose_request_the_ea_holds_is_reported_nothing_yet(exec_venue):
    h, order = await submitted_stop(exec_venue)

    assert await one_report(h, order) is None
    assert order.client_order_id not in await exit_reports(h)


@pytest.mark.parametrize(
    ("held", "status", "level"),
    [(1.08, OrderStatus.ACCEPTED, "1.08000"), (0.0, OrderStatus.REJECTED, None)],
    ids=["applied", "never-applied"],
)
async def test_an_exit_whose_answer_was_lost_is_reported_from_the_position(
    exec_venue, held, status, level
):
    h, order = await submitted_stop(exec_venue)
    await h.verdict(mirror.TRADE_RETCODE_CONNECTION, comment="No connection")
    h.advance(5.1)
    at(h, sl=held)

    report = await one_report(h, order)

    assert (report.order_status, report.venue_order_id) == (
        status,
        VenueOrderId(f"{POSITION}-SL-1"),
    )
    if level is not None:
        assert report.trigger_price == Price.from_str(level)


async def test_a_submitted_exit_a_later_one_displaced_is_reported_canceled(exec_venue):
    h, first = await submitted_stop(exec_venue)
    second = h.place(stop(h, trigger="1.08200"), ticket=f"{POSITION}-SL-2", position=POSITION)
    h.advance(5.1)
    at(h, sl=1.082)

    reports = await exit_reports(h)

    assert [reports[order.client_order_id].order_status for order in (first, second)] == [
        OrderStatus.CANCELED,
        OrderStatus.ACCEPTED,
    ]


@pytest.mark.parametrize(
    ("event", "held", "level"),
    [
        (TestEventStubs.order_pending_update, 1.083, "1.08300"),
        (TestEventStubs.order_pending_cancel, 1.081, "1.08100"),
    ],
    ids=["pending-update", "pending-cancel"],
)
async def test_an_exit_pending_a_change_the_ea_no_longer_holds_reports_the_venues_level(
    exec_venue, event, held, level
):
    h = build_client(exec_venue)
    order = h.place(stop(h), ticket=f"{POSITION}-SL-1", position=POSITION)
    order.apply(event(order))
    h.cache.update_order(order)
    await h.connect()
    at(h, sl=held)

    report = await one_report(h, order)

    assert (report.order_status, report.trigger_price) == (
        OrderStatus.ACCEPTED,
        Price.from_str(level),
    )


async def test_a_level_no_exit_of_nts_explains_is_reported_as_an_order_nt_does_not_know(
    exec_venue,
):
    h = build_client(exec_venue)
    h.place(stop(h), ticket=f"{POSITION}-SL-1", position=POSITION)
    await h.connect()
    at(h, sl=1.08, tp=1.1, volume=0.01, time_update_msc=1_760_000_007_000)

    (unknown,) = [
        report
        for report in await order_reports(h, open_only=True)
        if report.client_order_id is None
    ]
    (again,) = [
        report
        for report in await order_reports(h, open_only=True)
        if report.client_order_id is None
    ]

    assert again.venue_order_id == unknown.venue_order_id
    assert (
        unknown.venue_order_id,
        unknown.venue_position_id,
        unknown.order_status,
        unknown.order_side,
        unknown.order_type,
        unknown.price,
        unknown.quantity,
        unknown.filled_qty,
        unknown.reduce_only,
        unknown.time_in_force,
        unknown.ts_accepted,
    ) == (
        VenueOrderId(f"{POSITION}-TP-0"),
        PositionId(str(POSITION)),
        OrderStatus.ACCEPTED,
        OrderSide.SELL,
        OrderType.LIMIT,
        Price.from_str("1.10000"),
        Quantity.from_str("0.010"),
        Quantity.from_str("0.000"),
        True,
        TimeInForce.GTC,
        1_760_000_007_000_000_000,
    )


async def test_another_traders_levels_report_nothing(exec_venue):
    h = await connected(exec_venue)
    at(h, sl=1.07, tp=1.1, magic=1)

    assert await order_reports(h) == []


async def test_a_submitted_exit_of_a_position_the_venue_closed_is_reported_canceled(exec_venue):
    h, order = await submitted_stop(exec_venue)
    h.venue.positions_get.side_effect = holding()
    closing = opening_deal()._replace(
        ticket=7102, entry=mirror.DEAL_ENTRY_OUT, time_msc=1_760_000_009_000
    )
    deals = [opening_deal(), closing]
    h.venue.history_deals_get.side_effect = history(deals, position_deals=deals)

    report = await one_report(h, order)

    assert report.order_status == OrderStatus.CANCELED


@pytest.mark.parametrize("channel", ["targeted", "bulk"])
async def test_a_partly_executed_exit_whose_amend_the_ea_holds_is_reported_nothing_yet(
    exec_venue, channel
):
    h, order, _ = await occupied(exec_venue)
    deal = bracket_deal(ticket=7101, order=9901, volume=0.005)
    await turn(h, deals=[deal])
    h.venue.positions_get.side_effect = holding(long_position(sl=1.08, tp=1.1, volume=0.005))
    h.venue.history_deals_get.side_effect = history([deal], [opening_deal(), deal])
    h.venue.history_orders_get.side_effect = order_history(execution_order(volume_initial=0.005))
    order.apply(TestEventStubs.order_pending_update(order))
    h.cache.update_order(order)
    await h.client._modify_order(modify_command(order, trigger_price=Price.from_str("1.08300")))

    if channel == "targeted":
        assert await one_report(h, order) is None
    else:
        assert order.client_order_id not in await exit_reports(h)


async def test_a_stop_and_target_both_standing_at_the_ea_are_both_reported_nothing_yet(exec_venue):
    h = await connected(exec_venue)
    at(h)
    stop_order, target_order = stop(h), target(h)
    await submit(h, stop_order)
    await submit(h, target_order)

    reports = await exit_reports(h)

    assert [await one_report(h, order) for order in (stop_order, target_order)] == [None, None]
    assert stop_order.client_order_id not in reports
    assert target_order.client_order_id not in reports
