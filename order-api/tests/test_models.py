"""Testovi domain modela — HTTP ugovor (forbid) i event envelope."""
from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.domain.models import CreateOrderRequest, OrderCreatedEvent


class TestCreateOrderRequest:
    def test_validan_zahtev(self):
        req = CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=2)
        assert req.orderId == "ord-1"
        assert req.quantity == 2

    def test_forbid_odbija_nepoznato_polje(self):
        # extra="forbid" → tipfeler u imenu polja se odmah vidi (422), ne proguta se.
        with pytest.raises(ValidationError):
            CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=2, extra_polje="x")

    def test_kolicina_mora_biti_bar_1(self):
        with pytest.raises(ValidationError):
            CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=0)

    def test_prazan_order_id_die(self):
        with pytest.raises(ValidationError):
            CreateOrderRequest(orderId="", itemId="item-1", quantity=1)

    def test_kolicina_iznad_limita_die(self):
        with pytest.raises(ValidationError):
            CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=2_000_000)


class TestOrderCreatedEvent:
    def test_from_request_pravi_envelope(self):
        req = CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=3)
        evt = OrderCreatedEvent.from_request(req, correlation_id="cid-123")

        # poslovna polja prešla iz zahteva
        assert evt.orderId == "ord-1"
        assert evt.itemId == "item-1"
        assert evt.quantity == 3
        # correlation se prosledio
        assert evt.correlationId == "cid-123"
        # envelope metapodaci popunjeni
        assert evt.eventType == "OrderCreated"
        assert evt.eventVersion == 1
        assert evt.eventId  # nije prazan
        assert evt.occurredAt.endswith("Z")  # ISO-8601 UTC

    def test_event_id_je_jedinstven_po_eventu(self):
        # eventId je identitet PORUKE, ne porudžbine — dva eventa za isti
        # orderId imaju različite eventId-eve.
        req = CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=1)
        e1 = OrderCreatedEvent.from_request(req)
        e2 = OrderCreatedEvent.from_request(req)
        assert e1.eventId != e2.eventId
        assert e1.orderId == e2.orderId  # ali ista porudžbina

    def test_correlation_id_default_none(self):
        req = CreateOrderRequest(orderId="ord-1", itemId="item-1", quantity=1)
        evt = OrderCreatedEvent.from_request(req)
        assert evt.correlationId is None