"""Point d'entrée CLI : `python -m edf_tempo <input.csv> <output.csv>`.

Charge le calendrier Tempo sur la plage couverte par le CSV de conso, puis
calcule les coûts Base et Tempo pas par pas et écrit le résultat enrichi.
"""
from __future__ import annotations

import argparse
import os
from datetime import date
from pathlib import Path

from dotenv import load_dotenv

from .api import EdfTempoApi, OAuthCredential
from .calendar_loader import load_calendar
from .csv_parser import parse_consumption_csv
from .simulation import run_full_simulation
from .tarifs import TarifRates


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="edf_tempo",
        description="Simule les coûts Base vs Tempo sur un export Enedis.",
    )
    parser.add_argument("input_csv", type=Path, help="CSV Enedis 30 min")
    parser.add_argument("output_csv", type=Path, help="CSV enrichi à produire")
    parser.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=date(2021, 1, 1),
        help="Début du calendrier Tempo à charger (défaut: 2021-01-01)",
    )
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=date.today(),
        help="Fin du calendrier Tempo (défaut: aujourd'hui)",
    )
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
    calendar = load_calendar(api, args.start_date, args.end_date)
    tarifs = TarifRates()

    consumption = parse_consumption_csv(args.input_csv)
    enriched = run_full_simulation(consumption, calendar, tarifs)

    enriched.to_csv(args.output_csv, index=False, sep=";", decimal=",")
    totals = enriched[["simu_base", "simu_tempo"]].sum(numeric_only=True)
    print(enriched)
    print(totals)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
