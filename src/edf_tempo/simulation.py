"""Calculs de coûts à partir d'un DataFrame de conso 30 min.

Les fonctions sont pures : elles prennent un DataFrame en entrée, en renvoient
une copie enrichie, et ne touchent pas au système de fichiers ni au réseau.
"""
from __future__ import annotations

from datetime import time
from typing import Literal

import pandas as pd

from .api import CalendarDict
from .tarifs import Period, TarifRates, TempoColor

UNKNOWN_COLOR: Literal["NF"] = "NF"  # "Non Found" — date hors calendrier RTE


def classify_period(t: time, hp_start: time, hp_end: time) -> Period:
    """Renvoie 'HP' si l'heure est dans la plage Heures Pleines, sinon 'HC'."""
    return "HP" if hp_start <= t <= hp_end else "HC"


def annotate(
    df: pd.DataFrame, calendar: CalendarDict, tarifs: TarifRates
) -> pd.DataFrame:
    """Ajoute les colonnes period, color, power_kwh.

    Le DataFrame d'entrée doit contenir au moins une colonne `datetime` et
    une colonne `power_w` (cf. `csv_parser.parse_consumption_csv`).
    """
    out = df.copy()
    times = out["datetime"].dt.time
    dates = out["datetime"].dt.date

    out["period"] = [classify_period(t, tarifs.hp_start, tarifs.hp_end) for t in times]
    out["color"] = [calendar.get(d, UNKNOWN_COLOR) for d in dates]
    # Conso sur un pas de 30 min : énergie = puissance × 0,5 h, en kWh.
    out["power_kwh"] = out["power_w"] / 1000.0 / 2.0
    return out


def simulate_base(df: pd.DataFrame, tarifs: TarifRates) -> pd.DataFrame:
    """Ajoute la colonne `simu_base` (coût option Base, hors abonnement)."""
    out = df.copy()
    out["base_price"] = tarifs.base_price_kwh
    out["simu_base"] = out["power_kwh"] * tarifs.base_price_kwh
    return out


def simulate_tempo(df: pd.DataFrame, tarifs: TarifRates) -> pd.DataFrame:
    """Ajoute les colonnes `tempo_price` et `simu_tempo` (hors abonnement).

    Les pas dont la couleur n'est pas dans le calendrier (`NF`) reçoivent un
    prix `NaN` et un coût `NaN` — facile à filtrer en aval.
    """
    out = df.copy()

    def price_for(color: str, period: str) -> float:
        if color == UNKNOWN_COLOR:
            return float("nan")
        return tarifs.tempo_price(color, period)  # type: ignore[arg-type]

    out["tempo_price"] = [
        price_for(c, p) for c, p in zip(out["color"], out["period"])
    ]
    out["simu_tempo"] = out["power_kwh"] * out["tempo_price"]
    return out


def run_full_simulation(
    consumption: pd.DataFrame,
    calendar: CalendarDict,
    tarifs: TarifRates,
) -> pd.DataFrame:
    """Pipeline complet : annotate → simulate_base → simulate_tempo."""
    annotated = annotate(consumption, calendar, tarifs)
    with_base = simulate_base(annotated, tarifs)
    return simulate_tempo(with_base, tarifs)


def subscription_cost(df: pd.DataFrame, monthly_price: float) -> float:
    """Coût d'abonnement total au prorata-jour des mois couverts par le CSV.

    Pour chaque mois calendaire touché, on facture
    `(jours_couverts / jours_du_mois) × monthly_price`. Un CSV couvrant un mois
    complet paie exactement `monthly_price`; un CSV couvrant 15 jours en février
    paie `15/28 × monthly_price`.
    """
    if df.empty:
        return 0.0
    unique_days = df["datetime"].dt.normalize().drop_duplicates()
    by_month = unique_days.groupby(unique_days.dt.to_period("M")).size()
    prorata = sum(
        count / period.days_in_month for period, count in by_month.items()
    )
    return prorata * monthly_price


def compute_subscriptions(df: pd.DataFrame, tarifs: TarifRates) -> dict[str, float]:
    """Renvoie les coûts d'abonnement Base / HPHC / Tempo pour la plage du CSV."""
    return {
        "base": subscription_cost(df, tarifs.base_subscription_month),
        "hphc": subscription_cost(df, tarifs.hphc_subscription_month),
        "tempo": subscription_cost(df, tarifs.tempo_subscription_month),
    }


__all__ = [
    "classify_period",
    "annotate",
    "simulate_base",
    "simulate_tempo",
    "run_full_simulation",
    "subscription_cost",
    "compute_subscriptions",
    "UNKNOWN_COLOR",
]
