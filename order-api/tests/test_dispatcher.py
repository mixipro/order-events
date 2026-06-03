"""Testovi dispatcher logike i outbox idempotentnosti — bez Postgres/Kafka."""
from __future__ import annotations

import pytest

from app.core.config import Settings
from app.infrastructure.outbox import DuplicateOrderError
from app.services.outbox_dispatcher import OutboxDispatcher, _compute_backoff
from tests.fakes import FakeProducer, InMemoryOutbox


def _settings() -> Settings:
    return Settings(outbox_batch_size=10, outbox_max_attempts=3)


async def _enqueue(outbox, order_id="ord-1"):
    await outbox.enqueue(
        order_id=order_id, event_id="evt-1", topic="orders.created",
        partition_key=order_id, payload={"orderId": order_id, "correlationId": "cid-1"},
    )


class TestBackoff:
    def test_raste_sa_pokusajima(self):
        b1 = _compute_backoff(1).total_seconds()
        b2 = _compute_backoff(2).total_seconds()
        b3 = _compute_backoff(3).total_seconds()
        assert b1 < b2 < b3

    def test_ogranicen_na_60s(self):
        # i za veliki broj pokušaja, backoff ne sme da pobegne u beskonačnost
        assert _compute_backoff(100).total_seconds() <= 60 * 1.25  # base 60 + max jitter


class TestIdempotentnost:
    async def test_duplikat_order_id_die(self):
        outbox = InMemoryOutbox()
        await _enqueue(outbox, "ord-X")
        with pytest.raises(DuplicateOrderError):
            await _enqueue(outbox, "ord-X")  # isti orderId → odbijen


class TestDispatch:
    async def test_uspesna_objava_oznaci_published(self):
        outbox, producer = InMemoryOutbox(), FakeProducer()
        await _enqueue(outbox, "ord-OK")

        disp = OutboxDispatcher(outbox=outbox, producer=producer, settings=_settings())
        rows = await outbox.fetch_due(limit=10)
        await disp._dispatch_batch(rows)

        assert outbox.is_published("ord-OK")
        assert len(producer.published) == 1
        assert producer.published[0]["topic"] == "orders.created"

    async def test_kafka_pad_ne_oznaci_published_nego_retry(self):
        # OVO je outage scenario kao unit test: producer baca grešku →
        # red ostaje neobjavljen, attempts raste (umesto mark_published).
        outbox, producer = InMemoryOutbox(), FakeProducer(fail=True)
        await _enqueue(outbox, "ord-FAIL")

        disp = OutboxDispatcher(outbox=outbox, producer=producer, settings=_settings())
        rows = await outbox.fetch_due(limit=10)
        await disp._dispatch_batch(rows)

        assert not outbox.is_published("ord-FAIL")  # NIJE objavljen
        assert outbox.attempts("ord-FAIL") == 1     # zabeležen neuspeh
        assert len(producer.published) == 0         # ništa nije otišlo

    async def test_oporavak_posle_pada(self):
        # Kafka padne (fail=True) pa se vrati (fail=False) → red se objavi.
        outbox = InMemoryOutbox()
        await _enqueue(outbox, "ord-RECOVER")

        # 1. pad
        bad = FakeProducer(fail=True)
        disp = OutboxDispatcher(outbox=outbox, producer=bad, settings=_settings())
        # resetuj backoff na prošlost da fetch_due odmah vrati red
        rows = await outbox.fetch_due(limit=10)
        await disp._dispatch_batch(rows)
        assert not outbox.is_published("ord-RECOVER")

        # 2. oporavak — gurni next_attempt u prošlost pa probaj sa zdravim producerom
        outbox._rows[outbox._by_order["ord-RECOVER"]]["next_attempt_at"] = \
            __import__("datetime").datetime.now(__import__("datetime").timezone.utc)
        good = FakeProducer()
        disp2 = OutboxDispatcher(outbox=outbox, producer=good, settings=_settings())
        rows = await outbox.fetch_due(limit=10)
        await disp2._dispatch_batch(rows)

        assert outbox.is_published("ord-RECOVER")  # objavljen posle oporavka