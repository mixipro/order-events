"""Testovi domenske logike inventara — čista logika, bez Kafke/I-O."""
from __future__ import annotations

import pytest

from app.domain.inventory import (
    InMemoryInventory,
    InsufficientStock,
    ReservationResult,
)


class TestFromSpec:
    def test_parsira_visestruke_artikle(self):
        inv = InMemoryInventory.from_spec("item-1:10,item-2:5,item-3:100")
        assert inv.level("item-1") == 10
        assert inv.level("item-2") == 5
        assert inv.level("item-3") == 100

    def test_prazan_spec_daje_prazan_inventar(self):
        inv = InMemoryInventory.from_spec("")
        assert inv.snapshot() == {}

    def test_ignorise_visak_razmaka(self):
        inv = InMemoryInventory.from_spec(" item-1 : 10 , item-2:5 ")
        assert inv.level("item-1") == 10
        assert inv.level("item-2") == 5

    def test_nepoznat_artikl_je_nula(self):
        inv = InMemoryInventory.from_spec("item-1:10")
        assert inv.level("ne-postoji") == 0


class TestReserve:
    def test_uspesna_rezervacija_smanjuje_stanje(self):
        inv = InMemoryInventory({"item-1": 10})
        result = inv.reserve(item_id="item-1", quantity=3)
        assert isinstance(result, ReservationResult)
        assert result.reserved == 3
        assert result.remaining == 7
        assert inv.level("item-1") == 7

    def test_rezervacija_do_nule(self):
        inv = InMemoryInventory({"item-1": 5})
        result = inv.reserve(item_id="item-1", quantity=5)
        assert result.remaining == 0

    def test_nedovoljno_zaliha_die_insufficient(self):
        inv = InMemoryInventory({"item-1": 2})
        with pytest.raises(InsufficientStock) as exc:
            inv.reserve(item_id="item-1", quantity=5)
        # izuzetak nosi dijagnostiku
        assert exc.value.item_id == "item-1"
        assert exc.value.requested == 5
        assert exc.value.available == 2
        # stanje NIJE promenjeno posle neuspeha
        assert inv.level("item-1") == 2

    def test_nepoznat_artikl_uvek_odbijen(self):
        inv = InMemoryInventory({"item-1": 10})
        with pytest.raises(InsufficientStock):
            inv.reserve(item_id="ne-postoji", quantity=1)

    def test_nula_ili_negativna_kolicina_die_value_error(self):
        inv = InMemoryInventory({"item-1": 10})
        with pytest.raises(ValueError):
            inv.reserve(item_id="item-1", quantity=0)
        with pytest.raises(ValueError):
            inv.reserve(item_id="item-1", quantity=-1)

    def test_uzastopne_rezervacije_se_akumuliraju(self):
        # Ovo je tačno DUP scenario na nivou logike: 3×5 sa item-3:100 → 85.
        inv = InMemoryInventory({"item-3": 100})
        inv.reserve(item_id="item-3", quantity=5)
        inv.reserve(item_id="item-3", quantity=5)
        inv.reserve(item_id="item-3", quantity=5)
        assert inv.level("item-3") == 85


class TestSnapshot:
    def test_snapshot_je_kopija(self):
        inv = InMemoryInventory({"item-1": 10})
        snap = inv.snapshot()
        snap["item-1"] = 999  # menjanje kopije ne sme da utiče na inventar
        assert inv.level("item-1") == 10
