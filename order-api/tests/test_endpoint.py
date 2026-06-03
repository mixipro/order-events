"""Endpoint testovi preko FastAPI TestClient — bez mreže, bez lifespan-a.

Podmećemo InMemoryOutbox u app.state, pa zaobilazimo pravi lifespan
(koji bi otvarao Postgres pool i Kafka producer). Tako testiramo SAMO
HTTP sloj: validaciju, status kodove, idempotentnost na nivou API-ja.
"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app
from tests.fakes import InMemoryOutbox


@pytest.fixture
def client():
    app = create_app()
    # Podmetni fake outbox + settings DIREKTNO u app.state.
    # NE koristimo 'with TestClient(...)' jer bi to pokrenulo lifespan
    # (koji otvara pravi Postgres pool i Kafka producer).
    app.state.outbox = InMemoryOutbox()
    app.state.settings = Settings()
    app.state.ready = True
    return TestClient(app)  # bez 'with' → lifespan se NE pokreće

def _order(order_id="ord-1", item="item-1", qty=2) -> dict:
    return {"orderId": order_id, "itemId": item, "quantity": qty}


class TestCreateOrderEndpoint:
    def test_validan_zahtev_vraca_202(self, client):
        r = client.post("/orders", json=_order("ord-100"))
        assert r.status_code == 202
        body = r.json()
        assert body["orderId"] == "ord-100"
        assert body["status"] == "ACCEPTED"
        assert body["duplicate"] is False
        assert body["eventId"]

    def test_duplikat_vraca_200(self, client):
        # prvi → 202, drugi isti orderId → 200 duplicate
        first = client.post("/orders", json=_order("ord-DUP"))
        assert first.status_code == 202

        second = client.post("/orders", json=_order("ord-DUP"))
        assert second.status_code == 200
        body = second.json()
        assert body["duplicate"] is True
        assert body["status"] == "DUPLICATE"

    def test_nevalidan_payload_vraca_422(self, client):
        # nepoznato polje (extra="forbid")
        r = client.post("/orders", json={**_order("ord-X"), "hack": 1})
        assert r.status_code == 422

    def test_negativna_kolicina_vraca_422(self, client):
        r = client.post("/orders", json=_order("ord-Y", qty=0))
        assert r.status_code == 422

    def test_red_je_u_outbox_posle_202(self, client):
        client.post("/orders", json=_order("ord-Z"))
        outbox = client.app.state.outbox
        # red postoji i nije objavljen (dispatcher u testu ne radi)
        assert outbox.is_published("ord-Z") is False  # postoji, čeka dispatcher