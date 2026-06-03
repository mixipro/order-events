"""Kafka producer — Faza 4 (async, idempotent).

Dve promene u odnosu na Fazu 1-3:
1. enable.idempotence=true → broker dedupliira producer retry-je (PID + seq).
2. publish() je async i čeka delivery callback umesto blokirajućeg flush(),
   da ne zaustavi event loop dok dispatcher radi.
"""
from __future__ import annotations

import asyncio

from confluent_kafka import KafkaError, Producer

from app.core.config import Settings
from app.core.logging import get_logger

log = get_logger("order-api.producer")


class KafkaProducer:
    def __init__(self, settings: Settings) -> None:
        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": settings.kafka_client_id,
            "acks": "all",
            "enable.idempotence": True,  # broker dedup producer retry-ja
            "max.in.flight.requests.per.connection": 5,
            "retries": 2_147_483_647,  # retry do delivery.timeout.ms
        })
        self._poll_task: asyncio.Task | None = None
        self._stopped = False

    async def start(self) -> None:
        # poll() servisira delivery callback-e; vrtimo ga u pozadini.
        self._poll_task = asyncio.create_task(self._poll_loop(), name="producer-poll")

    async def _poll_loop(self) -> None:
        try:
            while not self._stopped:
                self._producer.poll(0)
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            pass

    async def publish(
            self,
            *,
            topic: str,
            key: str,
            value: bytes,
            headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        """Objavi poruku i SAČEKAJ potvrdu isporuke (bez blokiranja event loop-a)."""
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()

        def _on_delivery(err: KafkaError | None, _msg) -> None:
            if err is None:
                loop.call_soon_threadsafe(future.set_result, None)
            else:
                loop.call_soon_threadsafe(
                    future.set_exception, RuntimeError(f"delivery failed: {err}")
                )

        self._producer.produce(
            topic=topic, key=key.encode("utf-8"), value=value,
            headers=headers or [], on_delivery=_on_delivery,
        )
        await future  # diže izuzetak ako isporuka ne uspe

    async def stop(self) -> None:
        self._stopped = True
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._producer.flush, 10.0)
        log.info("producer.stopped")
