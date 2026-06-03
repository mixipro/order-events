"""Test doubles — in-memory zamene za Postgres outbox i Kafka producer.

Isti potpis kao prave klase, ali bez I/O. Omogućavaju da testiramo
dispatcher i endpoint logiku bez Docker-a, brokera i baze.
"""
from __future__ import annotations

from datetime import datetime, timezone

from app.infrastructure.outbox import DuplicateOrderError, OutboxRow


class InMemoryOutbox:
    """Outbox u memoriji. Isti async potpis kao prava Outbox klasa."""

    def __init__(self) -> None:
        self._rows: dict[int, dict] = {}
        self._by_order: dict[str, int] = {}
        self._next_id = 1

    async def connect(self) -> None:  # no-op (nema pool-a)
        pass

    async def close(self) -> None:
        pass

    async def enqueue(self, *, order_id, event_id, topic, partition_key, payload) -> None:
        if order_id in self._by_order:
            raise DuplicateOrderError(order_id)
        row_id = self._next_id
        self._next_id += 1
        self._rows[row_id] = {
            "id": row_id, "order_id": order_id, "event_id": event_id,
            "topic": topic, "partition_key": partition_key, "payload": payload,
            "attempts": 0, "published": False,
            "next_attempt_at": datetime.now(timezone.utc),
            "created_at": datetime.now(timezone.utc),
        }
        self._by_order[order_id] = row_id

    async def fetch_due(self, *, limit) -> list[OutboxRow]:
        now = datetime.now(timezone.utc)
        due = [
            r for r in self._rows.values()
            if not r["published"] and r["next_attempt_at"] <= now
        ]
        due.sort(key=lambda r: r["id"])
        return [
            OutboxRow(
                id=r["id"], order_id=r["order_id"], event_id=r["event_id"],
                topic=r["topic"], partition_key=r["partition_key"],
                payload=r["payload"], attempts=r["attempts"],
                created_at=r["created_at"],
            )
            for r in due[:limit]
        ]

    async def mark_published(self, ids) -> None:
        for i in ids:
            self._rows[i]["published"] = True

    async def record_failure(self, *, row_id, error, backoff_until) -> None:
        r = self._rows[row_id]
        r["attempts"] += 1
        r["last_error"] = error
        r["next_attempt_at"] = backoff_until

    async def pending_count(self) -> int:
        return sum(1 for r in self._rows.values() if not r["published"])

    # --- test helpers ---
    def is_published(self, order_id: str) -> bool:
        return self._rows[self._by_order[order_id]]["published"]

    def attempts(self, order_id: str) -> int:
        return self._rows[self._by_order[order_id]]["attempts"]


class FakeProducer:
    """Producer koji beleži objavljeno. Može da simulira pad Kafke."""

    def __init__(self, *, fail: bool = False) -> None:
        self.published: list[dict] = []
        self.fail = fail

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def publish(self, *, topic, key, value, headers=None) -> None:
        if self.fail:
            raise RuntimeError("simulated Kafka outage")
        self.published.append({"topic": topic, "key": key, "value": value, "headers": headers})