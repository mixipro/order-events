"""DLQ producer — šalje neobradive poruke na dead-letter topic.

Kada poruka ne može da se obradi (permanentna greška ili iscrpljeni retry-ji),
ne smemo da je beskonačno reprocesiramo (poison message blokira ceo poll loop)
niti da je tiho odbacimo (gubitak podatka). Umesto toga šaljemo je na DLQ topic
sa dijagnostičkim headerima — operater kasnije može da je pregleda, popravi
uzrok, i po potrebi replay-uje.
"""
from __future__ import annotations

from confluent_kafka import Producer

from app.core.config import Settings
from app.core.logging import get_logger

log = get_logger("inventory.dlq")


class DlqProducer:
    def __init__(self, settings: Settings) -> None:
        self._topic = settings.dlq_topic
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": settings.kafka_client_id + "-dlq",
                "acks": "all",
                "enable.idempotence": True,
            }
        )

    def send(
            self,
            *,
            key: bytes | None,
            value: bytes,
            error_type: str,
            error_detail: str,
            original_topic: str,
            attempts: int,
            correlation_id: str | None = None,
    ) -> None:
        """Pošalji originalnu poruku na DLQ sa dijagnostičkim headerima."""
        headers = [
            ("x-error-type", error_type.encode("utf-8")),
            ("x-error-detail", error_detail[:500].encode("utf-8")),
            ("x-original-topic", original_topic.encode("utf-8")),
            ("x-attempts", str(attempts).encode("utf-8")),
        ]
        if correlation_id:
            headers.append(("x-correlation-id", correlation_id.encode("utf-8")))

        self._producer.produce(
            topic=self._topic,
            key=key,
            value=value,  # originalni payload, nepromenjen
            headers=headers,
        )
        self._producer.flush(5.0)  # sačekaj potvrdu — DLQ poruka ne sme da se izgubi
        log.warning(
            "message.sent_to_dlq",
            error_type=error_type, original_topic=original_topic, attempts=attempts,
        )

    def close(self) -> None:
        self._producer.flush(5.0)
