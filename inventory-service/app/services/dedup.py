"""Dedup za obrađene event-ove (consumer-side idempotentnost).

At-least-once isporuka znači da ista poruka može stići dvaput (npr. consumer
padne POSLE obrade a PRE commit-a → Kafka je redostavi). Bez zaštite, to bi
značilo dvostruku rezervaciju zaliha za isti event.

Dedup ide po eventId-u ("da li sam baš OVU poruku već obradio"), ne po
orderId-u — jer orderId idempotentnost je već rešena na producer strani
(UNIQUE u outbox-u). Ova dva sloja pokrivaju različite failure putanje.

Store je bounded LRU set u memoriji:
* Bounded — da ne raste beskonačno. Drži poslednjih N eventId-eva.
* In-memory — konzistentno sa in-memory inventarom; oba se resetuju na
  restart. U produkciji bi ovo bio Redis/baza sa TTL-om, deljen između
  instanci consumer-a.
"""
from __future__ import annotations

from collections import OrderedDict


class SeenEvents:
    """Bounded skup viđenih eventId-eva (LRU evikcija najstarijih)."""

    def __init__(self, maxlen: int = 10_000) -> None:
        self._maxlen = maxlen
        # OrderedDict kao LRU: ključ = eventId, vrednost nije bitna.
        self._seen: OrderedDict[str, None] = OrderedDict()

    def seen(self, event_id: str) -> bool:
        """True ako je eventId već viđen (i osveži mu poziciju kao 'skoro korišćen')."""
        if event_id in self._seen:
            self._seen.move_to_end(event_id)
            return True
        return False

    def add(self, event_id: str) -> None:
        """Zabeleži eventId. Izbaci najstariji ako pređemo kapacitet."""
        self._seen[event_id] = None
        self._seen.move_to_end(event_id)
        if len(self._seen) > self._maxlen:
            self._seen.popitem(last=False)  # izbaci najstariji (FIFO/LRU)

    def __len__(self) -> int:
        return len(self._seen)