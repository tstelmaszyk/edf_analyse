"""Tests du client API RTE — sans I/O réseau (réponses mockées)."""
from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pytest

from edf_tempo.api import (
    EdfTempoApi,
    OAuthCredential,
    RteApiError,
    fetch_access_token,
    parse_calendar_json,
    parse_calendar_xml,
)


# --- parsing pur ------------------------------------------------------------


def test_parse_calendar_json():
    payload = """
    {
      "tempo_like_calendars": {
        "values": [
          {"start_date": "2024-01-01T00:00:00+01:00", "value": "BLUE"},
          {"start_date": "2024-01-02T00:00:00+01:00", "value": "RED"}
        ]
      }
    }
    """
    result = parse_calendar_json(payload)
    assert result == {date(2024, 1, 1): "BLUE", date(2024, 1, 2): "RED"}


def test_parse_calendar_xml_translates_french_colors():
    payload = """
    <Tempos>
      <Tempo><DateApplication>2024-01-01</DateApplication><Couleur>BLEU</Couleur></Tempo>
      <Tempo><DateApplication>2024-01-02</DateApplication><Couleur>ROUGE</Couleur></Tempo>
      <Tempo><DateApplication>2024-01-03</DateApplication><Couleur>BLANC</Couleur></Tempo>
    </Tempos>
    """
    result = parse_calendar_xml(payload)
    assert result == {
        date(2024, 1, 1): "BLUE",
        date(2024, 1, 2): "RED",
        date(2024, 1, 3): "WHITE",
    }


def test_parse_calendar_xml_handles_single_entry():
    payload = """
    <Tempos>
      <Tempo><DateApplication>2024-01-01</DateApplication><Couleur>BLEU</Couleur></Tempo>
    </Tempos>
    """
    assert parse_calendar_xml(payload) == {date(2024, 1, 1): "BLUE"}


# --- OAuth ------------------------------------------------------------------


def test_fetch_access_token_returns_token():
    fake_response = MagicMock()
    fake_response.status_code = 200
    fake_response.json.return_value = {"access_token": "abc", "expires_in": 3600}
    with patch("edf_tempo.api.requests.post", return_value=fake_response) as post:
        token = fetch_access_token(OAuthCredential("ZmFrZQ=="))
    assert token == "abc"
    post.assert_called_once()


def test_fetch_access_token_raises_on_http_error():
    fake_response = MagicMock(status_code=401, text="unauthorized")
    with patch("edf_tempo.api.requests.post", return_value=fake_response):
        with pytest.raises(RteApiError, match="OAuth failed"):
            fetch_access_token(OAuthCredential("ZmFrZQ=="))


# --- requêtes calendrier ----------------------------------------------------


def test_fetch_calendar_dispatches_on_content_type():
    json_resp = MagicMock(status_code=200, text='{"tempo_like_calendars":{"values":[]}}')
    json_resp.headers = {"Content-Type": "application/json; charset=utf-8"}
    with patch("edf_tempo.api.requests.get", return_value=json_resp):
        api = EdfTempoApi(access_token="tok")
        assert api.fetch_calendar(date(2024, 1, 1), date(2024, 1, 2)) == {}


def test_fetch_calendar_rejects_window_too_large():
    api = EdfTempoApi(access_token="tok")
    with pytest.raises(ValueError, match="366"):
        api.fetch_calendar(date(2020, 1, 1), date(2022, 1, 1))


def test_fetch_calendar_rejects_future_end_date():
    from datetime import timedelta

    today = date.today()
    api = EdfTempoApi(access_token="tok")
    with pytest.raises(ValueError, match="futur"):
        api.fetch_calendar(today, today + timedelta(days=30))
