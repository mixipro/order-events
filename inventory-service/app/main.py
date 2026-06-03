"""Inventory Service — worker entrypoint (Faza 6: dedup + retry + DLQ)."""
from __future__ import annotations

import signal
import sys
import time

from confluent_kafka import KafkaException, Message

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.domain.inventory import InMemoryInventory
from app.infrastructure.dlq_producer import DlqProducer
from app.infrastructure.kafka_consumer import KafkaConsumer
from app.infrastructure.ops_server import OpsServer
from app.services.dedup import SeenEvents
from app.services.order_processor import (
    DuplicateSkipped,
    OrderProcessor,
    PermanentError,
    Rejected,
    Reserved,
    TransientError,
)


def _correlation_from(msg: Message) -> str | None:
    """Izvuci correlationId iz Kafka headera ako postoji (za DLQ trag)."""
    for k, v in (msg.headers() or []):
        if k == "correlationId" and v:
            return v.decode("utf-8", errors="replace")
    return None


def main() -> int:
    settings = get_settings()
    configure_logging(level=settings.log_level, as_json=settings.log_json)
    log = get_logger("inventory.main")

    ops = OpsServer(settings.ops_port)
    ops.start()

    inventory = InMemoryInventory.from_spec(settings.initial_stock)
    log.info("inventory.loaded", stock=inventory.snapshot())

    seen = SeenEvents(maxlen=settings.dedup_max_size)
    consumer = KafkaConsumer(settings)
    consumer.subscribe([settings.orders_topic])
    dlq = DlqProducer(settings)
    processor = OrderProcessor(inventory=inventory, seen=seen)

    stop = {"flag": False}

    def _stop(signum, _frame):
        log.info("signal.received", signal=signum)
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    ops.set_ready(True)
    log.info(
        "app.ready",
        topic=settings.orders_topic, group=settings.consumer_group,
        bootstrap=settings.kafka_bootstrap_servers,
    )

    try:
        while not stop["flag"]:
            try:
                msg = consumer.poll(timeout_s=1.0)
            except KafkaException as exc:
                log.error("consumer.poll_error", error=str(exc))
                continue
            if msg is None:
                continue

            _handle_message(
                msg=msg, processor=processor, consumer=consumer,
                dlq=dlq, settings=settings, log=log,
            )
    finally:
        log.info("app.stopping")
        ops.set_ready(False)
        dlq.close()
        consumer.close()
        ops.stop()

    return 0


def _handle_message(*, msg, processor, consumer, dlq, settings, log) -> None:
    """Obradi jednu poruku: klasifikuj ishod → commit / retry / DLQ.

    Strategija po ishodu:
    * Reserved / Rejected / DuplicateSkipped → uspešno završeno, commit.
    * PermanentError → poruka je trajno loša, retry nema smisla → DLQ, commit.
    * TransientError → probaj ponovo do max_processing_attempts; ako i dalje
      pada → DLQ, commit.

    U svim slučajevima na kraju commit-ujemo offset: poruka je "obrađena" u
    smislu da smo doneli konačnu odluku (uspeh, odbijanje, ili premeštanje u
    DLQ). Tako poison message ne blokira loop zauvek.
    """
    attempts = 0
    while True:
        attempts += 1
        try:
            outcome = processor.handle(msg)
        except Exception as exc:
            # Neočekivana greška iz processor-a → tretiraj kao transient.
            outcome = TransientError(detail=f"unexpected: {exc}")

        if isinstance(outcome, (Reserved, Rejected, DuplicateSkipped)):
            consumer.commit(msg)
            return

        if isinstance(outcome, PermanentError):
            _to_dlq(msg, dlq, settings, "permanent", outcome.detail, attempts, log)
            consumer.commit(msg)
            return

        # TransientError
        if attempts < settings.max_processing_attempts:
            log.warning(
                "process.transient_retry",
                attempt=attempts, max=settings.max_processing_attempts,
                detail=outcome.detail, offset=msg.offset(),
            )
            time.sleep(settings.retry_backoff_s)
            continue  # probaj ponovo

        # iscrpljeni retry-ji → DLQ
        _to_dlq(msg, dlq, settings, "transient", outcome.detail, attempts, log)
        consumer.commit(msg)
        return


def _to_dlq(msg, dlq, settings, error_type, detail, attempts, log) -> None:
    try:
        dlq.send(
            key=msg.key(),
            value=msg.value(),
            error_type=error_type,
            error_detail=detail,
            original_topic=settings.orders_topic,
            attempts=attempts,
            correlation_id=_correlation_from(msg),
        )
    except Exception:
        # Ako i DLQ slanje pukne, loguj ali ipak commit (da ne zaglavimo loop).
        # Trade-off: u krajnjem slučaju izgubimo poruku, ali ne blokiramo sve
        # ostale. Alternativa (ne commit-ovati) bi zaglavila ceo consumer.
        log.exception("dlq.send_failed", offset=msg.offset())


if __name__ == "__main__":
    sys.exit(main())
