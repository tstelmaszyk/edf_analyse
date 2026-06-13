"""Point d'entrée CLI : `python -m edf_tempo <input.csv> <output.csv>`.

Charge le calendrier Tempo sur la plage couverte par le CSV de conso, puis
calcule les coûts Base et Tempo pas par pas et écrit le résultat enrichi.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from .api import EdfTempoApi, OAuthCredential
from .calendar_loader import load_calendar
from .csv_parser import parse_consumption_csv
from .simulation import compute_subscriptions, run_full_simulation
from .tarifs import TarifRates


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="edf_tempo",
        description="Simule les coûts Base vs Tempo sur un export Enedis.",
    )
    parser.add_argument("input_csv", type=Path, help="CSV Enedis 30 min")
    parser.add_argument("output_csv", type=Path, help="CSV enrichi à produire")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    args = _parse_args(argv)

    basic_auth = os.environ.get("RTE_BASIC_AUTH")
    if not basic_auth:
        raise SystemExit(
            "RTE_BASIC_AUTH manquant : ajoute-le dans un fichier .env "
            "(voir .env.example) ou exporte-le dans le shell."
        )
    credential = OAuthCredential(basic_auth_b64=basic_auth)
    api = EdfTempoApi.from_credential(credential)
    tarifs = TarifRates()

    consumption = parse_consumption_csv(args.input_csv)
    csv_dates = consumption["datetime"].dt.date
    calendar = load_calendar(api, csv_dates.min(), csv_dates.max())
    enriched = run_full_simulation(consumption, calendar, tarifs)

    enriched.to_csv(args.output_csv, index=False, sep=";", decimal=",")

    energy = enriched[["simu_base", "simu_tempo"]].sum(numeric_only=True)
    subs = compute_subscriptions(enriched, tarifs)
    total_base = energy["simu_base"] + subs["base"]
    total_tempo = energy["simu_tempo"] + subs["tempo"]

    print(enriched)
    print()
    print(f"{'':14}{'Base':>12}{'Tempo':>12}")
    print(f"{'Énergie':14}{energy['simu_base']:>12.2f}{energy['simu_tempo']:>12.2f}")
    print(f"{'Abonnement':14}{subs['base']:>12.2f}{subs['tempo']:>12.2f}")
    print(f"{'TOTAL (€)':14}{total_base:>12.2f}{total_tempo:>12.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
