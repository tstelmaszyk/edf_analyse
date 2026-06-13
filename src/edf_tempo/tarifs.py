"""Constantes tarifaires EDF (Tarif Bleu : Base, Heures Pleines/Creuses, Tempo).

Source : https://particulier.edf.fr/content/dam/2-Actifs/Documents/Offres/Grille_prix_Tarif_Bleu.pdf
Les valeurs ci-dessous correspondent à une grille tarifaire datée ; à actualiser
avant chaque nouvelle simulation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import time
from typing import Literal

Period = Literal["HP", "HC"]
TempoColor = Literal["BLUE", "WHITE", "RED"]


@dataclass(frozen=True)
class TarifRates:
    """Grille de prix complète (€/kWh et abonnement mensuel)."""

    # Heures Pleines / Heures Creuses
    hp_start: time = time(6, 0, 0)
    hp_end: time = time(22, 0, 0)

    # Option Base
    base_price_kwh: float = 0.2516
    base_subscription_month: float = 9.63

    # Option Heures Pleines / Heures Creuses
    hphc_hp_price_kwh: float = 0.27
    hphc_hc_price_kwh: float = 0.2068
    hphc_subscription_month: float = 13.01

    # Option Tempo
    tempo_subscription_month: float = 12.96
    tempo_blue_hc_kwh: float = 0.1296
    tempo_blue_hp_kwh: float = 0.1609
    tempo_white_hc_kwh: float = 0.1486
    tempo_white_hp_kwh: float = 0.1894
    tempo_red_hc_kwh: float = 0.1568
    tempo_red_hp_kwh: float = 0.7562

    def tempo_price(self, color: TempoColor, period: Period) -> float:
        """Renvoie le prix Tempo €/kWh pour une couleur et une période données."""
        table: dict[tuple[TempoColor, Period], float] = {
            ("BLUE", "HC"): self.tempo_blue_hc_kwh,
            ("BLUE", "HP"): self.tempo_blue_hp_kwh,
            ("WHITE", "HC"): self.tempo_white_hc_kwh,
            ("WHITE", "HP"): self.tempo_white_hp_kwh,
            ("RED", "HC"): self.tempo_red_hc_kwh,
            ("RED", "HP"): self.tempo_red_hp_kwh,
        }
        return table[(color, period)]
