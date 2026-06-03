"""Testovi dedup skupa."""
from __future__ import annotations

from app.services.dedup import SeenEvents


def test_prvi_put_nije_vidjen():
    s = SeenEvents()
    assert s.seen("evt-1") is False


def test_posle_add_je_vidjen():
    s = SeenEvents()
    s.add("evt-1")
    assert s.seen("evt-1") is True


def test_razliciti_eventi_nezavisni():
    s = SeenEvents()
    s.add("evt-1")
    assert s.seen("evt-1") is True
    assert s.seen("evt-2") is False


def test_bounded_izbacuje_najstarije():
    s = SeenEvents(maxlen=3)
    s.add("a");
    s.add("b");
    s.add("c")
    assert len(s) == 3
    s.add("d")  # prelazi kapacitet → izbacuje 'a' (najstariji)
    assert len(s) == 3
    assert s.seen("a") is False  # izbačen
    assert s.seen("d") is True  # najnoviji ostaje


def test_seen_osvezava_lru_poziciju():
    # ako pristupiš 'a', on više nije najstariji
    s = SeenEvents(maxlen=3)
    s.add("a");
    s.add("b");
    s.add("c")
    s.seen("a")  # 'a' postaje skoro-korišćen
    s.add("d")  # sad 'b' treba da ode (najstariji), ne 'a'
    assert s.seen("b") is False
    assert s.seen("a") is True
