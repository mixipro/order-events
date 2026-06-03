"""Kafka consumer wrapper.

Ključna odluka: enable.auto.commit = False. Sami commit-ujemo offset, i to
TEK NAKON što smo poruku uspešno obradili. Time dobijamo at-least-once
semantiku:

* Ako consumer padne POSLE obrade a PRE commit-a → Kafka redostavi poruku
  posle restarta (obradićemo je dvaput — zato nam treba idempotentnost,
  dodajemo je u Fazi 6).
* NIKAD ne izgubimo poruku zbog "commit pre obrade" (što bi auto-commit
  mogao da uradi).

Sa auto-commit-om bi Kafka periodično commit-ovala offset u pozadini, pa
bi poruka mogla biti označena kao "obrađena" iako je obrada pukla. To je
at-most-once i gubi poruke. Mi to NE želimo.
"""
from __future__ import annotations

from confluent_kafka import Consumer, KafkaException, Message

from app.core.config import Settings


class KafkaConsumer:
    def __init__(self, settings: Settings) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.consumer_group,
                "client.id": settings.kafka_client_id + "-consumer",
                "enable.auto.commit": settings.kafka_enable_auto_commit,
                "auto.offset.reset": settings.kafka_auto_offset_reset,
            }
        )

    def subscribe(self, topics: list[str]) -> None:
        self._consumer.subscribe(topics)

    def poll(self, timeout_s: float = 1.0) -> Message | None:
        """Povuci jednu poruku (ili None ako nema ničega u timeout-u)."""
        msg = self._consumer.poll(timeout=timeout_s)
        if msg is None:
            return None
        if msg.error():
            # Prave greške confluent-kafka diže kao izuzetak; ostalo
            # (npr. EOF particije) prosleđujemo pozivaocu da odluči.
            raise KafkaException(msg.error())
        return msg

    def commit(self, message: Message) -> None:
        """Commit offset-a SINHRONO (blokira do potvrde).

        asynchronous=False jer za at-least-once hoćemo potvrdu da je offset
        zaista commit-ovan pre nego što smatramo poruku završenom.
        """
        self._consumer.commit(message=message, asynchronous=False)

    def close(self) -> None:
        self._consumer.close()
