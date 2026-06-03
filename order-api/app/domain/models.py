"""Domain modeli za Order API.

Dva modela, namerno razdvojena:

* CreateOrderRequest — HTTP ugovor. Tačno ono što klijent sme da pošalje.
* OrderCreatedEvent  — ugovor ka Kafki. Nosi i metapodatke (eventId, vreme,
  tip, verzija) koje klijent ne zna ni ne treba da zna.

Razdvajanje "ono što uđe na API" od "ono što ide na wire" je svesna odluka:
HTTP ugovor i event ugovor evoluiraju nezavisno. Klijent ne treba da bude
svestan envelope metapodataka, a consumer ne treba da zavisi od oblika
HTTP zahteva.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


def _utcnow_iso() -> str:
    """ISO-8601 vreme u UTC sa 'Z' sufiksom (npr. 2025-01-01T12:00:00Z)."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class CreateOrderRequest(BaseModel):
    """Telo POST /orders zahteva."""

    # extra="forbid": ako klijent pošalje nepoznato polje, Pydantic vraća 422
    # umesto da ga tiho proguta. Strože je bolje za jasan API ugovor —
    # tipfeler u imenu polja se odmah vidi, ne nestaje bez traga.
    model_config = ConfigDict(extra="forbid")

    orderId: str = Field(min_length=1, max_length=128)
    itemId: str = Field(min_length=1, max_length=128)
    quantity: int = Field(ge=1, le=1_000_000)


class OrderCreatedEvent(BaseModel):
    """Event koji objavljujemo na orders.created topic.

    "Envelope" pattern: pored poslovnih polja (orderId, itemId, quantity),
    svaki event nosi i metapodatke koji čine integraciju robusnom:

    * eventId       — identitet OVE poruke (UUID). Različit od orderId.
                      Consumer dedup ide po eventId-u ("da li sam baš ovu
                      poruku već video"), ne po orderId-u.
    * eventType     — omogućava da više tipova događaja deli isti topic.
    * eventVersion  — omogućava evoluciju šeme bez lomljenja consumer-a.
    * occurredAt    — KADA se desilo (za razliku od "kada sam primio");
                      bitno kod replay-a istorije.
    * correlationId — provlači se kroz ceo sistem za praćenje jedne
                      porudžbine kroz log-ove (popunjavamo ga u Fazi 3).
    """

    model_config = ConfigDict(extra="forbid")

    eventId: str = Field(default_factory=lambda: str(uuid4()))
    eventType: Literal["OrderCreated"] = "OrderCreated"
    eventVersion: int = 1
    occurredAt: str = Field(default_factory=_utcnow_iso)
    correlationId: str | None = None
    orderId: str
    itemId: str
    quantity: int

    @classmethod
    def from_request(
            cls, req: CreateOrderRequest, correlation_id: str | None = None
    ) -> "OrderCreatedEvent":
        """Fabrika: pravi event iz validiranog HTTP zahteva."""
        return cls(
            orderId=req.orderId,
            itemId=req.itemId,
            quantity=req.quantity,
            correlationId=correlation_id,
        )
