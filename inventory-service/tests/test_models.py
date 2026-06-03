"""Testovi event modela — posebno tolerant reader (extra='ignore')."""
from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.domain.models import OrderCreated


def _valid_payload(**overrides) -> dict:
    base = {
        "eventId": "evt-1",
        "eventType": "OrderCreated",
        "occurredAt": "2026-06-02T12:00:00Z",
        "correlationId": "cid-1",
        "orderId": "ord-1",
        "itemId": "item-1",
        "quantity": 2,
    }
    base.update(overrides)
    return base


class TestOrderCreated:
    def test_parsira_validan_event(self):
        evt = OrderCreated.model_validate(_valid_payload())
        assert evt.orderId == "ord-1"
        assert evt.itemId == "item-1"
        assert evt.quantity == 2

    def test_tolerant_reader_ignorise_nepoznata_polja(self):
        # Ako order-api doda novo polje, inventory NE sme da pukne.
        payload = _valid_payload(novoPolje="vrednost", josJedno=123)
        evt = OrderCreated.model_validate(payload)
        assert evt.orderId == "ord-1"  # parsiralo se uprkos viška polja

    def test_correlation_id_je_opcioni(self):
        payload = _valid_payload()
        del payload["correlationId"]
        evt = OrderCreated.model_validate(payload)
        assert evt.correlationId is None

    def test_pogresan_event_type_die(self):
        with pytest.raises(ValidationError):
            OrderCreated.model_validate(_valid_payload(eventType="SomethingElse"))

    def test_kolicina_mora_biti_bar_1(self):
        with pytest.raises(ValidationError):
            OrderCreated.model_validate(_valid_payload(quantity=0))

    def test_fali_obavezno_polje_die(self):
        payload = _valid_payload()
        del payload["orderId"]
        with pytest.raises(ValidationError):
            OrderCreated.model_validate(payload)
