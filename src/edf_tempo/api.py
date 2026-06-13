"""Client API RTE pour le calendrier Tempo.

Doc OAuth2 : https://data.rte-france.com/documents/20182/22648/FR_GuideOauth2_v5.1.pdf
Doc API    : https://data.rte-france.com/catalog/-/api/doc/user-guide/Tempo+Like+Supply+Contract/1.1
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Literal
from zoneinfo import ZoneInfo

import requests
import xmltodict

OAUTH_URL = "https://digital.iservices.rte-france.com/token/oauth/"
TEMPO_URL = (
    "https://digital.iservices.rte-france.com/open_api/"
    "tempo_like_supply_contract/v1/tempo_like_calendars"
)
DEFAULT_TIMEOUT = 10.0
_PARIS_TZ = ZoneInfo("Europe/Paris")

Color = Literal["BLUE", "WHITE", "RED"]
CalendarDict = dict[date, Color]

# L'API XML renvoie les couleurs en français.
_COLOR_FR_TO_EN: dict[str, Color] = {
    "ROUGE": "RED",
    "BLANC": "WHITE",
    "BLEU": "BLUE",
}


class RteApiError(RuntimeError):
    """Erreur côté API RTE (authentification ou requête calendrier)."""


@dataclass(frozen=True)
class OAuthCredential:
    """Credential Basic Auth encodé en base64 (cf. portail data.rte-france.com)."""

    basic_auth_b64: str


def fetch_access_token(credential: OAuthCredential, *, timeout: float = DEFAULT_TIMEOUT) -> str:
    """Récupère un bearer token OAuth2 auprès de RTE."""
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Authorization": f"Basic {credential.basic_auth_b64}",
    }
    response = requests.post(OAUTH_URL, headers=headers, timeout=timeout)
    if response.status_code != 200:
        raise RteApiError(
            f"OAuth failed ({response.status_code}): {response.text[:200]}"
        )
    payload = response.json()
    if "access_token" not in payload:
        raise RteApiError(f"OAuth response missing access_token: {payload}")
    return payload["access_token"]


class EdfTempoApi:
    """Client minimaliste pour l'endpoint tempo_like_calendars."""

    def __init__(self, access_token: str, *, timeout: float = DEFAULT_TIMEOUT):
        self.access_token = access_token
        self.timeout = timeout

    @classmethod
    def from_credential(
        cls, credential: OAuthCredential, *, timeout: float = DEFAULT_TIMEOUT
    ) -> "EdfTempoApi":
        return cls(fetch_access_token(credential, timeout=timeout), timeout=timeout)

    def _request(self, start_date: date, end_date: date) -> requests.Response:
        if start_date > end_date:
            raise ValueError("start_date doit être ≤ end_date.")
        if (end_date - start_date).days > 365:
            raise ValueError("La plage doit faire au plus 365 jours.")
        if end_date > date.today():
            raise ValueError("La date de fin est dans le futur.")

        # L'API RTE traite end_date comme exclusif (borne midnight Paris) :
        # on envoie le jour suivant pour rendre `end_date` inclusif côté appelant.
        params = {
            "start_date": _paris_midnight_iso(start_date),
            "end_date": _paris_midnight_iso(end_date + timedelta(days=1)),
            "fallback_status": "false",
        }
        headers = {"Authorization": f"Bearer {self.access_token}"}
        return requests.get(TEMPO_URL, headers=headers, params=params, timeout=self.timeout)

    def fetch_calendar(self, start_date: date, end_date: date) -> CalendarDict:
        """Renvoie un dict {date: couleur} pour la plage demandée.

        L'API alterne JSON et XML selon un bug amont — on accepte les deux.
        """
        response = self._request(start_date, end_date)
        if response.status_code != 200:
            raise RteApiError(
                f"Tempo calendar request failed ({response.status_code}): "
                f"{response.text[:200]}"
            )
        content_type = (response.headers.get("Content-Type") or "").lower()
        if "json" in content_type:
            return parse_calendar_json(response.text)
        if "xml" in content_type:
            return parse_calendar_xml(response.text)
        raise RteApiError(f"Content-Type RTE inattendu: {content_type!r}")


def _paris_midnight_iso(day: date) -> str:
    """Construit un ISO 8601 minuit Paris avec offset DST correct."""
    return datetime.combine(day, time.min, _PARIS_TZ).isoformat()


def parse_calendar_json(body: str) -> CalendarDict:
    """Parse la réponse JSON de l'API Tempo."""
    payload = json.loads(body)
    try:
        entries = payload["tempo_like_calendars"]["values"]
    except KeyError as e:
        raise RteApiError(f"Schéma JSON inattendu: clé manquante {e}") from e
    out: CalendarDict = {}
    for entry in entries:
        raw_date = str(entry["start_date"])[:10]
        out[date.fromisoformat(raw_date)] = entry["value"]
    return out


def parse_calendar_xml(body: str) -> CalendarDict:
    """Parse la réponse XML de l'API Tempo (couleurs en français)."""
    data = xmltodict.parse(body)
    try:
        entries = data["Tempos"]["Tempo"]
    except KeyError as e:
        raise RteApiError(f"Schéma XML inattendu: clé manquante {e}") from e
    if isinstance(entries, dict):  # un seul jour → xmltodict renvoie un dict
        entries = [entries]
    out: CalendarDict = {}
    for entry in entries:
        raw_date = str(entry["DateApplication"])[:10]
        color_fr = entry["Couleur"]
        try:
            out[date.fromisoformat(raw_date)] = _COLOR_FR_TO_EN[color_fr]
        except KeyError as e:
            raise RteApiError(f"Couleur RTE inconnue: {color_fr!r}") from e
    return out
