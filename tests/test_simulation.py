"""Tests des simulateurs tarifaires (Base / HP-HC / Tempo)."""
from __future__ import annotations

import math
from datetime import datetime, time

import pandas as pd
import pytest

from edf_tempo.simulation import (
    UNKNOWN_COLOR,
    BaseSimulator,
    HPHCSimulator,
    TempoSimulator,
    classify_period,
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


# --- BaseSimulator ----------------------------------------------------------


def test_base_simulator_uses_flat_rate(sample_df, tarifs):
    sim = BaseSimulator(tarifs)
    detail = sim.run(sample_df)
    expected_kwh = pd.Series([1.0, 0.5, 2.0, 0.25], name="power_kwh")
    pd.testing.assert_series_equal(detail["power_kwh"], expected_kwh, check_names=False)
    expected_cost = expected_kwh * tarifs.base_price_kwh
    pd.testing.assert_series_equal(
        detail["simu_base"], expected_cost, check_names=False
    )
    assert sim.energy_cost() == pytest.approx(expected_cost.sum())


def test_base_simulator_total_includes_subscription(tarifs):
    days = pd.date_range("2024-01-01", "2024-01-31", freq="D")
    df = pd.DataFrame({"datetime": days, "power_w": [0] * len(days), "nature": ["Réelle"] * len(days)})
    sim = BaseSimulator(tarifs)
    sim.run(df)
    # Mois complet → abonnement = prix mensuel.
    assert sim.subscription_cost() == pytest.approx(tarifs.base_subscription_month)
    assert sim.total() == pytest.approx(tarifs.base_subscription_month)  # énergie nulle


# --- HPHCSimulator ----------------------------------------------------------


def test_hphc_simulator_splits_hp_hc(sample_df, tarifs):
    sim = HPHCSimulator(tarifs)
    detail = sim.run(sample_df)
    assert list(detail["period"]) == ["HP", "HC", "HP", "HP"]
    # Prix attendus : HP/HC du tarif HP/HC, pour les 4 lignes.
    expected_prices = [
        tarifs.hphc_hp_price_kwh,
        tarifs.hphc_hc_price_kwh,
        tarifs.hphc_hp_price_kwh,
        tarifs.hphc_hp_price_kwh,
    ]
    assert detail["hphc_price"].tolist() == pytest.approx(expected_prices)
    expected_cost = detail["power_kwh"] * detail["hphc_price"]
    pd.testing.assert_series_equal(detail["simu_hphc"], expected_cost, check_names=False)


# --- TempoSimulator ---------------------------------------------------------


def test_tempo_simulator_uses_color_and_period(sample_df, tarifs, calendar):
    sim = TempoSimulator(tarifs, calendar)
    detail = sim.run(sample_df)
    assert list(detail["color"]) == ["BLUE", "BLUE", "RED", UNKNOWN_COLOR]
    assert detail["tempo_price"].iloc[0] == pytest.approx(tarifs.tempo_blue_hp_kwh)
    assert detail["tempo_price"].iloc[1] == pytest.approx(tarifs.tempo_blue_hc_kwh)
    assert detail["tempo_price"].iloc[2] == pytest.approx(tarifs.tempo_red_hp_kwh)


def test_tempo_simulator_marks_dates_outside_calendar_as_nan(sample_df, tarifs, calendar):
    sim = TempoSimulator(tarifs, calendar)
    detail = sim.run(sample_df)
    assert math.isnan(detail["tempo_price"].iloc[3])
    assert math.isnan(detail["simu_tempo"].iloc[3])


# --- Détail 30 min + summary ------------------------------------------------


def test_run_stores_detail_dataframe_with_30min_rows(sample_df, tarifs, calendar):
    sims = [
        BaseSimulator(tarifs),
        HPHCSimulator(tarifs),
        TempoSimulator(tarifs, calendar),
    ]
    for sim in sims:
        detail = sim.run(sample_df)
        assert detail is sim.detail
        assert len(detail) == len(sample_df)
        assert "power_kwh" in detail.columns
        assert sim.cost_column in detail.columns
        assert sim.price_column in detail.columns


def test_summary_returns_energy_subscription_total(sample_df, tarifs, calendar):
    sim = TempoSimulator(tarifs, calendar)
    sim.run(sample_df)
    s = sim.summary()
    assert s["name"] == "Tempo"
    assert s["energie"] == pytest.approx(sim.energy_cost())
    assert s["abonnement"] == pytest.approx(sim.subscription_cost())
    assert s["total"] == pytest.approx(sim.energy_cost() + sim.subscription_cost())


def test_methods_require_run_before_use(tarifs):
    sim = BaseSimulator(tarifs)
    with pytest.raises(RuntimeError):
        sim.energy_cost()


# --- abonnements (helper inchangé) ------------------------------------------


def test_subscription_cost_empty_dataframe_is_zero():
    df = pd.DataFrame({"datetime": pd.to_datetime([])})
    assert subscription_cost(df, monthly_price=10.0) == 0.0


def test_subscription_cost_full_month_charges_exactly_one_month():
    days = pd.date_range("2024-01-01", "2024-01-31", freq="D")
    df = pd.DataFrame({"datetime": days})
    assert subscription_cost(df, monthly_price=12.0) == pytest.approx(12.0)


def test_subscription_cost_prorata_partial_month():
    # 14 jours de février 2024 (29 jours, année bissextile).
    days = pd.date_range("2024-02-01", "2024-02-14", freq="D")
    df = pd.DataFrame({"datetime": days})
    expected = (14 / 29) * 10.0
    assert subscription_cost(df, monthly_price=10.0) == pytest.approx(expected)


def test_subscription_cost_spans_multiple_months():
    days = pd.date_range("2024-01-01", "2024-02-15", freq="D")
    df = pd.DataFrame({"datetime": days})
    expected = (31 / 31 + 15 / 29) * 9.0
    assert subscription_cost(df, monthly_price=9.0) == pytest.approx(expected)


def test_subscription_cost_dedupes_intraday_rows():
    df = pd.DataFrame(
        {
            "datetime": [
                datetime(2024, 1, 1, 0, 0),
                datetime(2024, 1, 1, 12, 0),
                datetime(2024, 1, 1, 23, 30),
            ]
        }
    )
    assert subscription_cost(df, monthly_price=31.0) == pytest.approx(1.0)
