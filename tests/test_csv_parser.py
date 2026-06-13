"""Tests du parser CSV Enedis."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from edf_tempo.csv_parser import parse_consumption_csv

FIXTURE = Path(__file__).parent / "fixtures" / "mini_consumption.csv"


def test_parse_consumption_csv_drops_duplicates_and_assembles_datetime():
    df = parse_consumption_csv(FIXTURE)

    # 5 lignes attendues : 12:00 du 02/01, 12:30 du 02/01 (dédoublonnée),
    # puis 07:00 et 23:30 du 03/01.
    assert len(df) == 4
    assert list(df["datetime"]) == [
        datetime(2024, 1, 2, 12, 0, 0),
        datetime(2024, 1, 2, 12, 30, 0),
        datetime(2024, 1, 3, 7, 0, 0),
        datetime(2024, 1, 3, 23, 30, 0),
    ]
    assert list(df["power_w"]) == [2000, 1000, 500, 200]
    assert all(df["nature"] == "Réelle")


def test_parse_consumption_csv_columns_are_clean():
    df = parse_consumption_csv(FIXTURE)
    assert list(df.columns) == ["datetime", "power_w", "nature"]
