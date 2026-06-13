"""Parser du CSV de conso 30 min téléchargé depuis le portail client Enedis.

Format brut (séparateur `;`) :
- Ligne d'en-tête : `Date et heure de relève...;Puissance atteinte (W);Nature...`
- Puis alternance :
    - une ligne `dd/mm/yyyy;;` qui annonce la date
    - N lignes `HH:MM:SS;<watts>;<Nature>` pour les pas de 30 min de cette date
- Bug connu : certaines lignes sont dupliquées consécutivement (à dédoublonner).
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd
from charset_normalizer import from_path


def parse_consumption_csv(path: str | Path) -> pd.DataFrame:
    """Lit le CSV Enedis et renvoie un DataFrame avec colonnes propres.

    Colonnes de sortie :
        - `datetime` : pd.Timestamp (date + heure de la mesure)
        - `power_w`  : int (puissance moyenne sur le pas, en watts)
        - `nature`   : str (ex. "Réelle")
    """
    encoding = _detect_encoding(path)
    raw = pd.read_csv(
        path,
        sep=";",
        encoding=encoding,
        skiprows=_count_header_skiprows(path, encoding),
    )
    return _build_clean_dataframe(_drop_consecutive_duplicates(raw))


_CANDIDATE_ENCODINGS = ["utf_8", "cp1252", "latin_1"]


def _detect_encoding(path: str | Path) -> str:
    """Détecte l'encodage du fichier via charset_normalizer.

    On restreint aux encodages plausibles pour ces sources (UTF-8 ou Windows/Latin-1) :
    sans isolation, charset_normalizer confond parfois Latin-1 et mac_latin2 sur de
    petits fichiers, ce qui corrompt les accents. Repli sur `utf-8` si rien ne sort.
    """
    best_guess = from_path(path, cp_isolation=_CANDIDATE_ENCODINGS).best()
    return best_guess.encoding if best_guess else "utf_8"


def _count_header_skiprows(path: str | Path, encoding: str) -> int:
    """Compte les lignes à sauter avant la ligne d'en-tête `Date et heure...`.

    Certains exports Enedis ajoutent un titre ("Récapitulatif...") et une ligne vide
    avant l'en-tête réel ; sans skiprows, pandas prend le titre pour le header.
    """
    with open(path, encoding=encoding) as f:
        for i, line in enumerate(f):
            if line.lstrip().lower().startswith("date et heure"):
                return i
    return 0


def _drop_consecutive_duplicates(df: pd.DataFrame) -> pd.DataFrame:
    """Supprime les lignes consécutives strictement identiques (bug d'export)."""
    if df.empty:
        return df
    mask = (df != df.shift()).any(axis=1)
    return df.loc[mask].reset_index(drop=True)


def _build_clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Fusionne les lignes-date et les lignes-heure en un DataFrame plat."""
    date_col, power_col, nature_col = df.columns[0], df.columns[1], df.columns[2]

    current_date: str | None = None
    rows: list[dict] = []
    for first, power, nature in zip(df[date_col], df[power_col], df[nature_col]):
        text = "" if first is None else str(first)
        if "/" in text:
            current_date = text
        elif ":" in text and current_date is not None:
            dt = datetime.strptime(f"{current_date} {text}", "%d/%m/%Y %H:%M:%S")
            rows.append(
                {
                    "datetime": dt,
                    "power_w": int(power),
                    "nature": str(nature),
                }
            )

    return pd.DataFrame(rows, columns=["datetime", "power_w", "nature"])
