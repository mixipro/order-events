"""Outbox dispatcher — pozadinski task koji drenira outbox ka Kafki.

Ciklus:
    1. fetch_due() → uzmi neobjavljene redove kojima je vreme
    2. za svaki: objavi na Kafku
    3. uspeh → mark_published(); neuspeh → record_failure() sa backoff-om

Dispatcher NIKAD ne sme da umre — sve greške hvata i loguje, pa nastavlja.
"""
from __future__ import annotations

import asyncio
import random
from datetime import datetime, timedelta, timezone

from app.core.config import Settings
from app.core.logging import get_logger
from app.infrastructure.kafka_producer import KafkaProducer
from app.infrastructure.outbox import Outbox, OutboxRow

log = get_logger("order-api.dispatcher")


def _compute_backoff(attempts: int) -> timedelta:
    """Exponential backoff sa jitter-om, ograničen na 60s.

    attempts=1 → ~1s, 2 → ~2s, 3 → ~4s ... ali nikad više od 60s.
    Jitter (slučajni dodatak) sprečava da svi redovi pokušaju u istom trenutku.
    """
    base = min(60.0, 0.5 * (2 ** min(attempts, 8)))
    jitter = random.uniform(0, base * 0.2)
    return timedelta(seconds=base + jitter)


class OutboxDispatcher:
    def __init__(
        self, *, outbox: Outbox, producer: KafkaProducer, settings: Settings
    ) -> None:
        self._outbox = outbox
        self._producer = producer
        self._settings = settings
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="outbox-dispatcher")
        log.info("dispatcher.started")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=10.0)
            except asyncio.TimeoutError:
                self._task.cancel()
        log.info("dispatcher.stopped")

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                rows = await self._outbox.fetch_due(limit=self._settings.outbox_batch_size)
                if rows:
                    await self._dispatch_batch(rows)
                else:
                    # Ništa za sad — sačekaj poll interval (ili dok ne stigne stop).
                    try:
                        await asyncio.wait_for(
                            self._stop.wait(), timeout=self._settings.outbox_poll_interval_s
                        )
                    except asyncio.TimeoutError:
                        pass
            except Exception:
                # Dispatcher ne sme da umre. Loguj i nastavi.
                log.exception("dispatcher.iteration_failed")
                await asyncio.sleep(1.0)

    async def _dispatch_batch(self, rows: list[OutboxRow]) -> None:
        published: list[int] = []
        for row in rows:
            if await self._dispatch_one(row):
                published.append(row.id)
        if published:
            await self._outbox.mark_published(published)

    async def _dispatch_one(self, row: OutboxRow) -> bool:
        try:
            headers = [("eventId", row.event_id.encode("utf-8"))]
            cid = row.payload.get("correlationId")
            if cid:
                headers.append(("correlationId", cid.encode("utf-8")))

            await self._producer.publish(
                topic=row.topic,
                key=row.partition_key,
                value=_json_bytes(row.payload),
                headers=headers,
            )
            log.info("outbox.published", outbox_id=row.id, order_id=row.order_id, event_id=row.event_id)
            return True
        except Exception as exc:
            attempts = row.attempts + 1
            if attempts >= self._settings.outbox_max_attempts:
                # Previše pokušaja — parkiraj red daleko u budućnost za ručnu inspekciju.
                log.error("outbox.abandoned", outbox_id=row.id, order_id=row.order_id, attempts=attempts, error=str(exc))
                await self._outbox.record_failure(
                    row_id=row.id, error=str(exc),
                    backoff_until=datetime.now(timezone.utc) + timedelta(days=365),
                )
            else:
                backoff = _compute_backoff(attempts)
                log.warning("outbox.retry", outbox_id=row.id, order_id=row.order_id, attempts=attempts, backoff_s=round(backoff.total_seconds(), 1), error=str(exc))
                await self._outbox.record_failure(
                    row_id=row.id, error=str(exc),
                    backoff_until=datetime.now(timezone.utc) + backoff,
                )
            return False


def _json_bytes(payload: dict) -> bytes:
    import json
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")