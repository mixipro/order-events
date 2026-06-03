"""Transakcioni outbox (PostgreSQL, asyncpg).

order-api u handler-u upiše porudžbinu u outbox tabelu i odmah vrati 202.
Pozadinski dispatcher čita NEobjavljene redove i šalje ih na Kafku; tek na
potvrdu od Kafke red se označi kao objavljen.

Zašto outbox:
* Garancija da se porudžbina ne gubi ni ako Kafka padne (ostane u bazi,
  dispatcher je objavi kad Kafka oživi) — at-least-once isporuka.
* HTTP latencija odvojena od Kafka latencije (handler ne čeka broker).
* UNIQUE(order_id) je i API-level idempotentnost — duplikat se odbija
  na nivou baze.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

import asyncpg

from app.core.logging import get_logger

log = get_logger("order-api.outbox")


@dataclass(slots=True)
class OutboxRow:
    id: int
    order_id: str
    event_id: str
    topic: str
    partition_key: str
    payload: dict
    attempts: int
    created_at: datetime


class DuplicateOrderError(Exception):
    """orderId već postoji u outbox-u (idempotentnost)."""


class Outbox:
    """Async omotač oko outbox tabele preko asyncpg connection pool-a."""

    def __init__(self, dsn: str, *, min_size: int = 1, max_size: int = 10) -> None:
        self._dsn = dsn
        self._min_size = min_size
        self._max_size = max_size
        self._pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        """Otvori connection pool. Tabela je već kreirana preko init.sql."""
        self._pool = await asyncpg.create_pool(
            dsn=self._dsn,
            min_size=self._min_size,
            max_size=self._max_size,
            command_timeout=10.0,
        )
        log.info("outbox.connected")

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            log.info("outbox.closed")

    @property
    def _p(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Outbox pool nije otvoren (pozovi connect())")
        return self._pool

    async def enqueue(
            self,
            *,
            order_id: str,
            event_id: str,
            topic: str,
            partition_key: str,
            payload: dict,
    ) -> None:
        """Upiši event u outbox. Diže DuplicateOrderError ako orderId postoji."""
        try:
            async with self._p.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO outbox
                        (order_id, event_id, topic, partition_key, payload)
                    VALUES ($1, $2, $3, $4, $5::jsonb)
                    """,
                    order_id, event_id, topic, partition_key,
                    json.dumps(payload, separators=(",", ":")),
                )
        except asyncpg.UniqueViolationError as exc:
            raise DuplicateOrderError(order_id) from exc

    async def fetch_due(self, *, limit: int) -> list[OutboxRow]:
        """Povuci NEobjavljene redove kojima je došlo vreme za pokušaj.

        FOR UPDATE SKIP LOCKED: omogućava da više dispatcher instanci radi
        paralelno bez sukoba (svaka uzme svoje redove, preskoči zaključane).
        Čak i sa jednim dispatcher-om je bezbedno.
        """
        async with self._p.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    SELECT id,
                           order_id,
                           event_id,
                           topic,
                           partition_key,
                           payload,
                           attempts,
                           created_at
                    FROM outbox
                    WHERE published_at IS NULL
                      AND next_attempt_at <= now()
                    ORDER BY id ASC
                        LIMIT $1
                        FOR
                    UPDATE SKIP LOCKED
                    """,
                    limit,
                )
        return [
            OutboxRow(
                id=r["id"],
                order_id=r["order_id"],
                event_id=r["event_id"],
                topic=r["topic"],
                partition_key=r["partition_key"],
                payload=json.loads(r["payload"]) if isinstance(r["payload"], str) else r["payload"],
                attempts=r["attempts"],
                created_at=r["created_at"],
            )
            for r in rows
        ]

    async def mark_published(self, ids: Iterable[int]) -> None:
        ids = list(ids)
        if not ids:
            return
        async with self._p.acquire() as conn:
            await conn.execute(
                "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                ids,
            )

    async def record_failure(
            self, *, row_id: int, error: str, backoff_until: datetime
    ) -> None:
        async with self._p.acquire() as conn:
            await conn.execute(
                """
                UPDATE outbox
                SET attempts        = attempts + 1,
                    last_error      = $2,
                    next_attempt_at = $3
                WHERE id = $1
                """,
                row_id, error[:500], backoff_until,
            )

    async def pending_count(self) -> int:
        async with self._p.acquire() as conn:
            return await conn.fetchval(
                "SELECT count(*) FROM outbox WHERE published_at IS NULL"
            )

    async def stats(self) -> dict:
        """Read-only pregled outbox-a za ops/dashboard."""
        async with self._p.acquire() as conn:
            counts = await conn.fetchrow(
                """
                SELECT count(*)                      FILTER (WHERE published_at IS NULL)     AS pending, count(*) FILTER (WHERE published_at IS NOT NULL)  AS published, count(*) AS total,
                       coalesce(max(attempts), 0) AS max_attempts
                FROM outbox
                """
            )
            recent = await conn.fetch(
                """
                SELECT order_id,
                       event_id,
                       attempts,
                       published_at IS NOT NULL AS published,
                       created_at, left (coalesce (last_error, ''), 80) AS last_error
                FROM outbox
                ORDER BY id DESC
                    LIMIT 10
                """
            )
        return {
            "pending": counts["pending"],
            "published": counts["published"],
            "total": counts["total"],
            "max_attempts": counts["max_attempts"],
            "recent": [
                {
                    "orderId": r["order_id"],
                    "eventId": r["event_id"][:8],
                    "attempts": r["attempts"],
                    "published": r["published"],
                    "createdAt": r["created_at"].isoformat(),
                    "lastError": r["last_error"] or None,
                }
                for r in recent
            ],
        }
