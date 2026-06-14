"""Point d'entrée CLI : `python -m edf_tempo <input.csv> <output.csv>`.

Charge le calendrier Tempo sur la plage couverte par le CSV de conso, puis
calcule les coûts Base / HP-HC / Tempo pas par pas et écrit le résultat enrichi.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from .api import EdfTempoApi, OAuthCredential
from .calendar_loader import load_calendar
from .csv_parser import parse_consumption_csv
from .simulation import BaseSimulator, HPHCSimulator, TarifSimulator, TempoSimulator
from .tarifs import TarifRates


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="edf_tempo",
        description="Simule les coûts Base / HP-HC / Tempo sur un export Enedis.",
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

    simulators: list[TarifSimulator] = [
        BaseSimulator(tarifs),
        HPHCSimulator(tarifs),
        TempoSimulator(tarifs, calendar),
    ]
    for sim in simulators:
        sim.run(consumption)

    enriched = consumption.copy()
    for sim in simulators:
        assert sim.detail is not None
        own_cols = [c for c in sim.detail.columns if c not in enriched.columns]
        enriched = enriched.join(sim.detail[own_cols])
    enriched.to_csv(args.output_csv, index=False, sep=";", decimal=",")

    print(enriched)
    print()
    print(f"{'':10}{'Énergie':>12}{'Abonnement':>12}{'TOTAL':>12}")
    for sim in simulators:
        s = sim.summary()
        print(
            f"{s['name']:10}{s['energie']:>12.2f}{s['abonnement']:>12.2f}{s['total']:>12.2f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
