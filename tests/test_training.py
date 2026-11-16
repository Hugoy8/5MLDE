import numpy as np
import pytest

from bikeshare.config import load_config
from bikeshare.training import FEATURES, HourlyProfileBaseline, InsufficientDataError, temporal_split, train
from tests.conftest import make_hours


def test_features_exclude_target_and_its_components():
    assert not {"cnt", "casual", "registered", "instant", "dteday"} & set(FEATURES)


def test_temporal_split_never_trains_on_the_future():
    frame = make_hours(["2011-01", "2011-02", "2011-03"])
    train_df, test_df = temporal_split(frame, 1)
    assert set(test_df["dteday"].str[:7]) == {"2011-03"}
    assert train_df["dteday"].max() < test_df["dteday"].min()
    assert len(train_df) + len(test_df) == len(frame)


def test_single_month_is_not_enough_to_train(config_file):
    frame = make_hours(["2011-01"])
    with pytest.raises(InsufficientDataError):
        train(frame, make_hours(["2012-11"]), load_config(config_file))


def test_baseline_predicts_the_hourly_profile_and_falls_back_to_the_mean():
    frame = make_hours(["2011-01"])
    baseline = HourlyProfileBaseline().fit(frame[FEATURES], frame["cnt"])
    expected = frame.loc[(frame["hr"] == 8) & (frame["workingday"] == 1), "cnt"].mean()
    probe = frame[FEATURES].head(1).assign(hr=8, workingday=1)
    assert baseline.predict(probe)[0] == pytest.approx(expected)
    assert baseline.predict(probe.assign(hr=99))[0] == pytest.approx(frame["cnt"].mean())


def test_training_reports_finite_metrics_and_beats_the_baseline(config_file):
    result = train(
        make_hours(["2011-01", "2011-02", "2011-03"]),
        make_hours(["2012-11"], seed=1),
        load_config(config_file),
    )
    assert result.test_period[0].startswith("2011-03")
    assert result.n_train > result.n_test > 0
    for metrics in (result.test_metrics, result.qualification_metrics):
        assert all(np.isfinite(v) for v in metrics.values())
        assert metrics["mae"] < metrics["baseline_mae"]
    assert (result.qualification_predictions >= 0).all(), "perte de Poisson : comptages positifs"
