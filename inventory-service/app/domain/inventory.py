"""In-memory inventar i logika rezervacije.

Poslovna logika je namerno trivijalna — zadatak eksplicitno kaže da fokus
nije na njoj. Ali pravimo je kao zaseban, testabilan modul (ne ugurano u
consumer), jer je to čista granica: rezervacija ne zna ništa o Kafki.

Lock: consumer radi single-threaded (jedan poll loop), pa lock striktno
nije neophodan SAD. Ali ga držimo jer je jeftin i čini reserve() ispravnim
ako se store ikad pozove iz druge niti (npr. health/metrics server kasnije).
"""
from __future__ import annotations

import threading
from collections.abc import Mapping
from dataclasses import dataclass


class InsufficientStock(Exception):
    """Nema dovoljno zaliha za traženu količinu."""

    def __init__(self, *, item_id: str, requested: int, available: int) -> None:
        super().__init__(
            f"insufficient stock for {item_id}: requested {requested}, available {available}"
        )
        self.item_id = item_id
        self.requested = requested
        self.available = available


@dataclass(slots=True)
class ReservationResult:
    item_id: str
    reserved: int
    remaining: int


class InMemoryInventory:
    def __init__(self, initial: Mapping[str, int] | None = None) -> None:
        self._stock: dict[str, int] = dict(initial or {})
        self._lock = threading.Lock()

    @classmethod
    def from_spec(cls, spec: str) -> "InMemoryInventory":
        """Parsira 'item-1:10,item-2:5' u inventar."""
        initial: dict[str, int] = {}
        for piece in filter(None, (s.strip() for s in spec.split(","))):
            item_id, _, raw = piece.partition(":")
            initial[item_id.strip()] = int(raw.strip() or "0")
        return cls(initial)

    def level(self, item_id: str) -> int:
        with self._lock:
            return self._stock.get(item_id, 0)

    def reserve(self, *, item_id: str, quantity: int) -> ReservationResult:
        if quantity <= 0:
            raise ValueError("quantity must be positive")
        with self._lock:
            current = self._stock.get(item_id, 0)
            if current < quantity:
                # Nepoznat artikl → current=0 → uvek odbijen. To je razumno
                # ponašanje: ne rezervišemo nešto što ne postoji u inventaru.
                raise InsufficientStock(
                    item_id=item_id, requested=quantity, available=current
                )
            new_level = current - quantity
            self._stock[item_id] = new_level
            return ReservationResult(
                item_id=item_id, reserved=quantity, remaining=new_level
            )

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._stock)
