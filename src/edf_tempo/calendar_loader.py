"""Chargement du calendrier Tempo sur une plage arbitraire.

L'API RTE plafonne chaque requête à 366 jours : on découpe automatiquement
la plage demandée en sous-fenêtres et on fusionne les résultats.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Protocol

from .api import CalendarDict

MAX_WINDOW_DAYS = 365


class CalendarFetcher(Protocol):
    """Interface minimale attendue (compatible avec EdfTempoApi)."""

    def fetch_calendar(self, start_date: date, end_date: date) -> CalendarDict: ...


def load_calendar(
    fetcher: CalendarFetcher,
    start_date: date,
    end_date: date,
    *,
    window_days: int = MAX_WINDOW_DAYS,
) -> CalendarDict:
    """Charge le calendrier Tempo entre deux dates inclusivement.

    Les sous-fenêtres se chevauchent d'un jour (fin de la fenêtre N = début de
    la fenêtre N+1) pour éviter les trous aux bornes ; les couleurs en double
    sont écrasées sans conflit puisque l'API renvoie la même valeur.
    """
    if start_date > end_date:
        raise ValueError("start_date doit être <= end_date")
    if window_days <= 0 or window_days > MAX_WINDOW_DAYS:
        raise ValueError(f"window_days doit être dans (0, {MAX_WINDOW_DAYS}]")

    merged: CalendarDict = {}
    cursor = start_date
    while cursor < end_date:
        window_end = min(cursor + timedelta(days=window_days), end_date)
        merged.update(fetcher.fetch_calendar(cursor, window_end))
        if window_end == end_date:
            break
        cursor = window_end
    return merged
