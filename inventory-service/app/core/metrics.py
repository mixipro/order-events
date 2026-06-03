"""Prometheus metrike za inventory servis."""
from __future__ import annotations

from prometheus_client import Counter, Gauge

MESSAGES_PROCESSED = Counter(
    "inventory_messages_processed_total",
    "Broj obrađenih poruka po ishodu",
    labelnames=("outcome",),  # reserved | rejected | error
)

INVENTORY_LEVEL = Gauge(
    "inventory_stock_level",
    "Trenutni nivo zaliha po artiklu",
    labelnames=("item_id",),
)
