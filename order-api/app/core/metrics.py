"""Prometheus metrike za Order API."""
from __future__ import annotations

from prometheus_client import Counter

# Brojač primljenih porudžbina, sa labelom za ishod.
ORDERS_RECEIVED = Counter(
    "order_api_orders_received_total",
    "Broj primljenih zahteva za kreiranje porudžbine",
    labelnames=("result",),  # accepted | invalid
)

# Brojač objavljenih poruka na Kafku.
EVENTS_PUBLISHED = Counter(
    "order_api_events_published_total",
    "Broj uspešno objavljenih event-ova na Kafku",
)
