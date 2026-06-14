"""Calculs de coûts EDF par option tarifaire (Base, HP/HC, Tempo).

Chaque option est encapsulée dans une classe `TarifSimulator` qui, à partir
d'un DataFrame de conso 30 min, calcule :

- son propre DataFrame détaillé (`detail`) avec les colonnes prix/coût propres
  à l'option ;
- le coût énergie total ;
- l'abonnement au prorata-jour des mois couverts ;
- le total (énergie + abonnement) ;
- un résumé prêt à afficher.

Les classes ne se chaînent pas : chacune part de la conso brute et produit son
propre détail, ce qui évite toute collision de colonnes entre options.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import time
from typing import ClassVar, Literal

import pandas as pd

from .api import CalendarDict
from .tarifs import Period, TarifRates

UNKNOWN_COLOR: Literal["NF"] = "NF"  # "Non Found" — date hors calendrier RTE


def classify_period(t: time, hp_start: time, hp_end: time) -> Period:
    """Renvoie 'HP' si l'heure est dans la plage Heures Pleines, sinon 'HC'."""
    return "HP" if hp_start <= t <= hp_end else "HC"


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


class TarifSimulator(ABC):
    """Squelette commun à toutes les options tarifaires.

    Chaque sous-classe implémente `_compute` (colonnes propres à l'option) et
    expose son prix mensuel d'abonnement via `_monthly_subscription`.
    """

    name: ClassVar[str]
    cost_column: ClassVar[str]
    price_column: ClassVar[str]

    def __init__(self, tarifs: TarifRates):
        self.tarifs = tarifs
        self.detail: pd.DataFrame | None = None

    def run(self, consumption: pd.DataFrame) -> pd.DataFrame:
        """Produit le DataFrame 30 min enrichi pour cette option, le stocke et le renvoie."""
        out = consumption.copy()
        # Conso sur un pas de 30 min : énergie = puissance × 0,5 h, en kWh.
        out["power_kwh"] = out["power_w"] / 1000.0 / 2.0
        self.detail = self._compute(out)
        return self.detail

    @abstractmethod
    def _compute(self, df: pd.DataFrame) -> pd.DataFrame:
        """Ajoute les colonnes propres à l'option et renvoie le DataFrame."""

    @abstractmethod
    def _monthly_subscription(self) -> float:
        """Prix mensuel de l'abonnement pour cette option."""

    def _require_run(self) -> pd.DataFrame:
        if self.detail is None:
            raise RuntimeError(
                f"{type(self).__name__}.run(consumption) doit être appelé d'abord."
            )
        return self.detail

    def energy_cost(self) -> float:
        return float(self._require_run()[self.cost_column].sum())

    def subscription_cost(self) -> float:
        return subscription_cost(self._require_run(), self._monthly_subscription())

    def total(self) -> float:
        return self.energy_cost() + self.subscription_cost()

    def summary(self) -> dict[str, float | str]:
        return {
            "name": self.name,
            "energie": self.energy_cost(),
            "abonnement": self.subscription_cost(),
            "total": self.total(),
        }


class BaseSimulator(TarifSimulator):
    """Option Base : prix unique €/kWh, indépendant de l'heure et du jour."""

    name = "Base"
    cost_column = "simu_base"
    price_column = "base_price"

    def _compute(self, df: pd.DataFrame) -> pd.DataFrame:
        df["base_price"] = self.tarifs.base_price_kwh
        df["simu_base"] = df["power_kwh"] * self.tarifs.base_price_kwh
        return df

    def _monthly_subscription(self) -> float:
        return self.tarifs.base_subscription_month


class HPHCSimulator(TarifSimulator):
    """Option Heures Pleines / Heures Creuses."""

    name = "HP/HC"
    cost_column = "simu_hphc"
    price_column = "hphc_price"

    def _compute(self, df: pd.DataFrame) -> pd.DataFrame:
        period = [
            classify_period(t, self.tarifs.hp_start, self.tarifs.hp_end)
            for t in df["datetime"].dt.time
        ]
        df["period"] = period
        df["hphc_price"] = [
            self.tarifs.hphc_hp_price_kwh if p == "HP" else self.tarifs.hphc_hc_price_kwh
            for p in period
        ]
        df["simu_hphc"] = df["power_kwh"] * df["hphc_price"]
        return df

    def _monthly_subscription(self) -> float:
        return self.tarifs.hphc_subscription_month


class TempoSimulator(TarifSimulator):
    """Option Tempo : prix dépendant de la couleur du jour et de la période HP/HC."""

    name = "Tempo"
    cost_column = "simu_tempo"
    price_column = "tempo_price"

    def __init__(self, tarifs: TarifRates, calendar: CalendarDict):
        super().__init__(tarifs)
        self.calendar = calendar

    def _compute(self, df: pd.DataFrame) -> pd.DataFrame:
        times = df["datetime"].dt.time
        dates = df["datetime"].dt.date
        df["period"] = [
            classify_period(t, self.tarifs.hp_start, self.tarifs.hp_end) for t in times
        ]
        df["color"] = [self.calendar.get(d, UNKNOWN_COLOR) for d in dates]

        def price_for(color: str, period: str) -> float:
            if color == UNKNOWN_COLOR:
                return float("nan")
            return self.tarifs.tempo_price(color, period)  # type: ignore[arg-type]

        df["tempo_price"] = [price_for(c, p) for c, p in zip(df["color"], df["period"])]
        df["simu_tempo"] = df["power_kwh"] * df["tempo_price"]
        return df

    def _monthly_subscription(self) -> float:
        return self.tarifs.tempo_subscription_month


__all__ = [
    "classify_period",
    "subscription_cost",
    "TarifSimulator",
    "BaseSimulator",
    "HPHCSimulator",
    "TempoSimulator",
    "UNKNOWN_COLOR",
]
