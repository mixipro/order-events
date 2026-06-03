"""POST /orders endpoint — Faza 4 (outbox umesto direktnog publish-a)."""
from __future__ import annotations

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from app.core.logging import correlation_id_var, get_logger
from app.core.metrics import ORDERS_RECEIVED
from app.domain.models import CreateOrderRequest, OrderCreatedEvent
from app.infrastructure.outbox import DuplicateOrderError

router = APIRouter(tags=["orders"])
log = get_logger("order-api.orders")


@router.post("/orders", status_code=status.HTTP_202_ACCEPTED)
async def create_order(payload: CreateOrderRequest, request: Request):
    outbox = request.app.state.outbox
    settings = request.app.state.settings

    cid = correlation_id_var.get()
    event = OrderCreatedEvent.from_request(payload, correlation_id=cid)

    try:
        # Atomično upiši u outbox. Dispatcher će objaviti na Kafku.
        await outbox.enqueue(
            order_id=event.orderId,
            event_id=event.eventId,
            topic=settings.orders_topic,
            partition_key=event.orderId,
            payload=event.model_dump(),
        )
    except DuplicateOrderError:
        # Idempotentan POST: isti orderId → 200 (duplicate), NE kreiramo novi event.
        # Ovo rešava DUP-001 scenario na izvoru.
        ORDERS_RECEIVED.labels(result="duplicate").inc()
        log.info("order.duplicate", order_id=event.orderId)
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"orderId": event.orderId, "status": "DUPLICATE", "duplicate": True},
        )

    ORDERS_RECEIVED.labels(result="accepted").inc()
    log.info(
        "order.accepted",
        order_id=event.orderId, event_id=event.eventId,
        item_id=event.itemId, quantity=event.quantity,
    )
    return JSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={"orderId": event.orderId, "eventId": event.eventId, "status": "ACCEPTED", "duplicate": False},
    )
