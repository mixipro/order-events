"""Obrada jedne porudžbine sa klasifikacijom ishoda (Faza 6).

handle() vraća ishod umesto da samo loguje. Glavni loop na osnovu ishoda
odlučuje šta sa offset-om i da li ide u DLQ:

* Reserved / Rejected  → poslovni ishodi, commit normalno
* DuplicateSkipped      → dedup uhvatio, commit (već obrađeno)
* PermanentError        → poruka trajno neispravna (npr. nevalidan JSON),
                          retry nema smisla → DLQ
* TransientError        → privremena greška, vredi retry; posle N → DLQ

Klasifikacija je svesna granica: ne tretiramo "nema zaliha" (validan biznis
ishod) isto kao "ne mogu da parsiram poruku" (trajni kvar) ili "baza/mreža
trenutno ne radi" (prolazno).
"""
from __future__ import annotations

import json
from dataclasses import dataclass

from confluent_kafka import Message

from app.core.logging import correlation_id_var, get_logger
from app.core.metrics import INVENTORY_LEVEL, MESSAGES_PROCESSED
from app.domain.inventory import InMemoryInventory, InsufficientStock
from app.domain.models import OrderCreated
from app.services.dedup import SeenEvents

log = get_logger("inventory.processor")


# --- Ishodi obrade ---
@dataclass(slots=True)
class Reserved:
    order_id: str
    remaining: int


@dataclass(slots=True)
class Rejected:
    order_id: str
    available: int


@dataclass(slots=True)
class DuplicateSkipped:
    event_id: str


@dataclass(slots=True)
class PermanentError:
    detail: str


@dataclass(slots=True)
class TransientError:
    detail: str


Outcome = Reserved | Rejected | DuplicateSkipped | PermanentError | TransientError


class OrderProcessor:
    def __init__(self, *, inventory: InMemoryInventory, seen: SeenEvents) -> None:
        self._inventory = inventory
        self._seen = seen

    def handle(self, msg: Message) -> Outcome:
        # 1. Parsiranje — permanentna greška ako payload nije validan.
        try:
            payload = json.loads(msg.value().decode("utf-8"))
            event = OrderCreated.model_validate(payload)
        except Exception as exc:
            log.error("message.unparseable", error=str(exc), offset=msg.offset())
            MESSAGES_PROCESSED.labels(outcome="dlq").inc()
            return PermanentError(detail=f"unparseable: {exc}")

        cid = event.correlationId or event.eventId
        token = correlation_id_var.set(cid)
        try:
            # 2. Dedup — ako smo eventId već videli, preskoči (idempotentnost).
            if self._seen.seen(event.eventId):
                MESSAGES_PROCESSED.labels(outcome="duplicate").inc()
                log.info("order.duplicate_skipped", order_id=event.orderId, event_id=event.eventId)
                return DuplicateSkipped(event_id=event.eventId)

            # 3. Obrada — poslovni ishod (reserved ili rejected).
            try:
                result = self._inventory.reserve(
                    item_id=event.itemId, quantity=event.quantity
                )
                INVENTORY_LEVEL.labels(item_id=event.itemId).set(result.remaining)
                MESSAGES_PROCESSED.labels(outcome="reserved").inc()
                log.info(
                    "order.reserved",
                    order_id=event.orderId, item_id=event.itemId,
                    quantity=event.quantity, remaining=result.remaining,
                )
                # Zabeleži eventId TEK posle uspešne obrade.
                self._seen.add(event.eventId)
                return Reserved(order_id=event.orderId, remaining=result.remaining)

            except InsufficientStock as exc:
                MESSAGES_PROCESSED.labels(outcome="rejected").inc()
                log.info(
                    "order.rejected",
                    order_id=event.orderId, item_id=event.itemId,
                    requested=event.quantity, available=exc.available,
                )
                # Rejected je VALIDAN ishod — i njega beležimo kao obrađen.
                self._seen.add(event.eventId)
                return Rejected(order_id=event.orderId, available=exc.available)

        finally:
            correlation_id_var.reset(token)