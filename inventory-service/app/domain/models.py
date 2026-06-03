"""Domain modeli inventory servisa.

OrderCreated je event koji DOLAZI iz orders.created topic-a. Mora da se
poklapa sa onim što order-api objavljuje — to je ugovor između servisa.

extra="ignore" (ne "forbid" kao kod order-api): consumer treba da bude
TOLERANTAN na nepoznata polja. Ako order-api jednog dana doda novo polje,
inventory ne sme da pukne na njega. Ovo je "tolerant reader" princip —
budi striktan u onome što šalješ, tolerantan u onome što primaš.
"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class OrderCreated(BaseModel):
    """Event koji konzumiramo sa orders.created."""

    model_config = ConfigDict(extra="ignore")  # tolerantan reader

    eventId: str
    eventType: Literal["OrderCreated"]
    occurredAt: str
    correlationId: str | None = None
    orderId: str
    itemId: str
    quantity: int = Field(ge=1)
