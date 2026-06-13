"""Tests du chargeur de calendrier multi-fenêtres."""
from __future__ import annotations

from datetime import date

import pytest

from edf_tempo.calendar_loader import load_calendar


class FakeFetcher:
    """Fetcher en mémoire : renvoie la portion du calendrier dans la fenêtre."""

    def __init__(self, calendar: dict[date, str]):
        self._calendar = calendar
        self.calls: list[tuple[date, date]] = []

    def fetch_calendar(self, start_date: date, end_date: date) -> dict[date, str]:
        self.calls.append((start_date, end_date))
        return {d: c for d, c in self._calendar.items() if start_date <= d <= end_date}


def test_load_calendar_single_window():
    fetcher = FakeFetcher({date(2024, 1, 1): "BLUE", date(2024, 1, 2): "RED"})
    result = load_calendar(fetcher, date(2024, 1, 1), date(2024, 1, 5))
    assert result == {date(2024, 1, 1): "BLUE", date(2024, 1, 2): "RED"}
    assert len(fetcher.calls) == 1


def test_load_calendar_splits_into_multiple_windows():
    full = {date(2021, 1, 1) + _days(i): "BLUE" for i in range(1000)}
    fetcher = FakeFetcher(full)
    result = load_calendar(
        fetcher, date(2021, 1, 1), date(2021, 1, 1) + _days(999), window_days=300
    )
    assert result == full
    # 1000 jours / 300 → au moins 3 fenêtres.
    assert len(fetcher.calls) >= 3


def test_load_calendar_rejects_inverted_range():
    fetcher = FakeFetcher({})
    with pytest.raises(ValueError):
        load_calendar(fetcher, date(2024, 1, 2), date(2024, 1, 1))


def test_load_calendar_rejects_window_too_large():
    fetcher = FakeFetcher({})
    with pytest.raises(ValueError):
        load_calendar(
            fetcher, date(2024, 1, 1), date(2024, 1, 5), window_days=400
        )


def _days(n: int):
    from datetime import timedelta

    return timedelta(days=n)
