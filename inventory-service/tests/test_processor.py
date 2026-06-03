"""Testovi klasifikacije ishoda u OrderProcessor-u (Faza 6).

handle() vraća jedan od ishoda umesto da samo loguje. Ovde testiramo da
svaka grana vraća tačan tip — bez Kafke, bez Docker-a. Koristimo minimalan
FakeMessage koji oponaša confluent_kafka.Message (samo metode koje processor
zove: value/key/offset/headers).
"""
from __future__ import annotations

import json

from app.domain.inventory import InMemoryInventory
from app.services.dedup import SeenEvents
from app.services.order_processor import (
    DuplicateSkipped,
    OrderProcessor,
    PermanentError,
    Rejected,
    Reserved,
)


class FakeMessage:
    """Minimalni stub Kafka poruke — samo ono što processor koristi."""

    def __init__(self, value: bytes, key: bytes | None = None, offset: int = 0):
        self._value = value
        self._key = key
        self._offset = offset

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def offset(self) -> int:
        return self._offset

    def headers(self):
        return []


def _event(event_id: str = "evt-1", item_id: str = "item-1", quantity: int = 1) -> bytes:
    """Napravi validan OrderCreated payload kao bytes (kao da je sa Kafke)."""
    return json.dumps(
        {
            "eventId": event_id,
            "eventType": "OrderCreated",
            "occurredAt": "2026-06-02T12:00:00Z",
            "correlationId": "cid-1",
            "orderId": "ord-1",
            "itemId": item_id,
            "quantity": quantity,
        }
    ).encode("utf-8")


def _processor(spec: str = "item-1:10,item-2:1") -> OrderProcessor:
    inventory = InMemoryInventory.from_spec(spec)
    return OrderProcessor(inventory=inventory, seen=SeenEvents())


def test_reserved_kada_ima_dovoljno():
    proc = _processor()
    outcome = proc.handle(FakeMessage(_event(quantity=2)))
    assert isinstance(outcome, Reserved)
    assert outcome.order_id == "ord-1"
    assert outcome.remaining == 8  # 10 - 2


def test_rejected_kada_nema_dovoljno():
    proc = _processor(spec="item-1:1")
    outcome = proc.handle(FakeMessage(_event(quantity=5)))
    assert isinstance(outcome, Rejected)
    assert outcome.available == 1  # imala je samo 1


def test_rejected_za_nepoznat_artikl():
    # nepoznat artikl → current=0 → uvek odbijen (validan biznis ishod, NE greška)
    proc = _processor()
    outcome = proc.handle(FakeMessage(_event(item_id="ne-postoji", quantity=1)))
    assert isinstance(outcome, Rejected)
    assert outcome.available == 0


def test_duplicate_skipped_za_vidjen_eventid():
    proc = _processor()
    first = proc.handle(FakeMessage(_event(event_id="dup-1")))
    second = proc.handle(FakeMessage(_event(event_id="dup-1")))
    assert isinstance(first, Reserved)
    assert isinstance(second, DuplicateSkipped)
    assert second.event_id == "dup-1"


def test_dedup_ne_dira_zalihe_drugi_put():
    # ista poruka dvaput → zalihe se skinu SAMO jednom
    proc = _processor(spec="item-1:10")
    proc.handle(FakeMessage(_event(event_id="dup-2", quantity=3)))   # 10 → 7
    proc.handle(FakeMessage(_event(event_id="dup-2", quantity=3)))   # duplikat, preskočen
    # treća RAZLIČITA poruka da pročitamo nivo posredno
    out = proc.handle(FakeMessage(_event(event_id="evt-x", quantity=1)))  # 7 → 6
    assert isinstance(out, Reserved)
    assert out.remaining == 6  # da je duplikat skinuo, bilo bi manje


def test_permanent_error_za_nevalidan_json():
    proc = _processor()
    outcome = proc.handle(FakeMessage(b"ovo-nije-json"))
    assert isinstance(outcome, PermanentError)
    assert "unparseable" in outcome.detail


def test_permanent_error_za_pogresan_event_type():
    # validan JSON ali pogrešan eventType (Literal ne prolazi) → permanent
    bad = json.dumps({
        "eventId": "x",
        "eventType": "SomethingElse",
        "occurredAt": "t",
        "orderId": "o",
        "itemId": "item-1",
        "quantity": 1,
    }).encode("utf-8")
    proc = _processor()
    outcome = proc.handle(FakeMessage(bad))
    assert isinstance(outcome, PermanentError)


def test_dedup_ne_belezi_neispravnu_poruku():
    # nevalidan payload NE sme da uđe u seen (nemamo ni eventId)
    proc = _processor()
    proc.handle(FakeMessage(b"smece"))
    # validan event sa nekim eventId mora normalno da prođe (seen je čist)
    out = proc.handle(FakeMessage(_event(event_id="evt-clean")))
    assert isinstance(out, Reserved)
