"""Prétraitement et entraînement : features, split temporel, entrées invalides, baseline."""

import pytest

from src.preprocessing import FEATURES, PreprocessingError, build_features, coerce_values, temporal_split
from src.training import HourlyProfileBaseline
from tests.conftest import make_hours


def test_features_exclude_target_and_its_components():
    assert not {"cnt", "casual", "registered", "instant", "dteday"} & set(FEATURES)


def test_missing_feature_column_is_rejected():
    with pytest.raises(PreprocessingError, match="temp"):
        build_features(make_hours(["2011-01"]).drop(columns=["temp"]))


def test_non_numeric_value_refuses_training():
    """`temp = "chaud"` est refusé : une valeur invalide ne devient jamais un null silencieux."""
    frame = make_hours(["2011-01"])
    frame["temp"] = frame["temp"].astype(object)
    frame.loc[3, "temp"] = "chaud"
    with pytest.raises(PreprocessingError, match="non numérique"):
        coerce_values(frame)


def test_temporal_split_never_trains_on_the_future():
    frame = make_hours(["2011-01", "2011-02", "2011-03"])
    train_df, test_df = temporal_split(frame, 1)
    assert set(test_df["dteday"].str[:7]) == {"2011-03"}
    assert train_df["dteday"].max() < test_df["dteday"].min()
    assert not set(train_df["instant"]) & set(test_df["instant"])
    assert len(train_df) + len(test_df) == len(frame)


def test_baseline_predicts_the_hourly_profile_and_falls_back_to_the_mean():
    frame = make_hours(["2011-01"])
    baseline = HourlyProfileBaseline().fit(frame[FEATURES], frame["cnt"])
    expected = frame.loc[(frame["hr"] == 8) & (frame["workingday"] == 1), "cnt"].mean()
    probe = frame[FEATURES].head(1).assign(hr=8, workingday=1)
    assert baseline.predict(probe)[0] == pytest.approx(expected)
    assert baseline.predict(probe.assign(hr=99))[0] == pytest.approx(frame["cnt"].mean())
