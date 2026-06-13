"""Tests sanity-check de la grille tarifaire."""
from __future__ import annotations

import pytest

from edf_tempo.tarifs import TarifRates


def test_tempo_price_lookup_returns_expected_value():
    tarifs = TarifRates()
    assert tarifs.tempo_price("BLUE", "HC") == tarifs.tempo_blue_hc_kwh
    assert tarifs.tempo_price("RED", "HP") == tarifs.tempo_red_hp_kwh


def test_tempo_price_unknown_combination_raises():
    tarifs = TarifRates()
    with pytest.raises(KeyError):
        tarifs.tempo_price("GREEN", "HP")  # type: ignore[arg-type]
