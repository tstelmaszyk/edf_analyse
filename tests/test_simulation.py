"""Tests des fonctions de simulation (annotate / simulate_base / simulate_tempo)."""
from __future__ import annotations

import math
from datetime import date, datetime, time

import pandas as pd
import pytest

from edf_tempo.simulation import (
    UNKNOWN_COLOR,
    annotate,
    classify_period,
    compute_subscriptions,
    run_full_simulation,
    simulate_base,
    simulate_tempo,
    subscription_cost,
)
from edf_tempo.tarifs import TarifRates


def test_classify_period_boundaries():
    tarifs = TarifRates()
    assert classify_period(time(6, 0), tarifs.hp_start, tarifs.hp_end) == "HP"
    assert classify_period(time(22, 0), tarifs.hp_start, tarifs.hp_end) == "HP"
    assert classify_period(time(5, 59), tarifs.hp_start, tarifs.hp_end) == "HC"
    assert classify_period(time(22, 30), tarifs.hp_start, tarifs.hp_end) == "HC"
    assert classify_period(time(0, 0), tarifs.hp_start, tarifs.hp_end) == "HC"


@pytest.fixture
def sample_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "datetime": [
                datetime(2024, 1, 1, 12, 0),  # BLUE / HP
                datetime(2024, 1, 1, 2, 0),   # BLUE / HC
                datetime(2024, 1, 3, 12, 0),  # RED  / HP
                datetime(2024, 5, 1, 12, 0),  # hors calendrier
            ],
            "power_w": [2000, 1000, 4000, 500],
            "nature": ["Réelle"] * 4,
        }
    )


def test_annotate_adds_period_color_and_kwh(sample_df, tarifs, calendar):
    out = annotate(sample_df, calendar, tarifs)
    assert list(out["period"]) == ["HP", "HC", "HP", "HP"]
    assert list(out["color"]) == ["BLUE", "BLUE", "RED", UNKNOWN_COLOR]
    # 2 kW × 0,5 h = 1 kWh
    assert out["power_kwh"].tolist() == [1.0, 0.5, 2.0, 0.25]


def test_simulate_base_uses_flat_rate(sample_df, tarifs, calendar):
    annotated = annotate(sample_df, calendar, tarifs)
    out = simulate_base(annotated, tarifs)
    expected = annotated["power_kwh"] * tarifs.base_price_kwh
    pd.testing.assert_series_equal(
        out["simu_base"], expected, check_names=False
    )


def test_simulate_tempo_uses_color_and_period(sample_df, tarifs, calendar):
    annotated = annotate(sample_df, calendar, tarifs)
    out = simulate_tempo(annotated, tarifs)
    assert out["tempo_price"].iloc[0] == pytest.approx(tarifs.tempo_blue_hp_kwh)
    assert out["tempo_price"].iloc[1] == pytest.approx(tarifs.tempo_blue_hc_kwh)
    assert out["tempo_price"].iloc[2] == pytest.approx(tarifs.tempo_red_hp_kwh)
    # Date hors calendrier → NaN.
    assert math.isnan(out["tempo_price"].iloc[3])
    assert math.isnan(out["simu_tempo"].iloc[3])


def test_run_full_simulation_pipes_everything(sample_df, tarifs, calendar):
    out = run_full_simulation(sample_df, calendar, tarifs)
    assert {"period", "color", "power_kwh", "simu_base", "simu_tempo"} <= set(
        out.columns
    )
    # La 1re ligne : 1 kWh × prix BLUE HP.
    assert out["simu_tempo"].iloc[0] == pytest.approx(tarifs.tempo_blue_hp_kwh)


# --- abonnements ------------------------------------------------------------


def test_subscription_cost_empty_dataframe_is_zero():
    df = pd.DataFrame({"datetime": pd.to_datetime([])})
    assert subscription_cost(df, monthly_price=10.0) == 0.0


def test_subscription_cost_full_month_charges_exactly_one_month():
    # Tous les jours de janvier 2024 (31 jours) → exactement 1 mois.
    days = pd.date_range("2024-01-01", "2024-01-31", freq="D")
    df = pd.DataFrame({"datetime": days})
    assert subscription_cost(df, monthly_price=12.0) == pytest.approx(12.0)


def test_subscription_cost_prorata_partial_month():
    # 14 jours de février 2024 (29 jours, année bissextile) → 14/29 × prix.
    days = pd.date_range("2024-02-01", "2024-02-14", freq="D")
    df = pd.DataFrame({"datetime": days})
    expected = (14 / 29) * 10.0
    assert subscription_cost(df, monthly_price=10.0) == pytest.approx(expected)


def test_subscription_cost_spans_multiple_months():
    # 31 jours de janvier + 15 jours de février 2024.
    days = pd.date_range("2024-01-01", "2024-02-15", freq="D")
    df = pd.DataFrame({"datetime": days})
    expected = (31 / 31 + 15 / 29) * 9.0
    assert subscription_cost(df, monthly_price=9.0) == pytest.approx(expected)


def test_subscription_cost_dedupes_intraday_rows():
    # Plusieurs pas de 30 min sur la même journée ne comptent qu'un jour.
    df = pd.DataFrame(
        {
            "datetime": [
                datetime(2024, 1, 1, 0, 0),
                datetime(2024, 1, 1, 12, 0),
                datetime(2024, 1, 1, 23, 30),
            ]
        }
    )
    # 1 jour / 31 jours × 31 € = 1 €.
    assert subscription_cost(df, monthly_price=31.0) == pytest.approx(1.0)


def test_compute_subscriptions_returns_all_three_offers(tarifs):
    days = pd.date_range("2024-01-01", "2024-01-31", freq="D")
    df = pd.DataFrame({"datetime": days})
    subs = compute_subscriptions(df, tarifs)
    assert set(subs.keys()) == {"base", "hphc", "tempo"}
    assert subs["base"] == pytest.approx(tarifs.base_subscription_month)
    assert subs["hphc"] == pytest.approx(tarifs.hphc_subscription_month)
    assert subs["tempo"] == pytest.approx(tarifs.tempo_subscription_month)
