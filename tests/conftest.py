"""Fixtures partagées pour la suite de tests."""
from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from edf_tempo.tarifs import TarifRates

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def tarifs() -> TarifRates:
    return TarifRates()


@pytest.fixture
def calendar() -> dict[date, str]:
    return {
        date(2024, 1, 1): "BLUE",
        date(2024, 1, 2): "WHITE",
        date(2024, 1, 3): "RED",
    }
