"""Entraînement et évaluation : split temporel, modèle, baseline et métriques."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, RegressorMixin
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

# casual et registered décomposent la cible (cnt = casual + registered) : les
# utiliser serait une fuite. instant et dteday servent au suivi, pas à prédire.
FEATURES = [
    "season",
    "yr",
    "mnth",
    "hr",
    "holiday",
    "weekday",
    "workingday",
    "weathersit",
    "temp",
    "atemp",
    "hum",
    "windspeed",
]
TARGET = "cnt"


class InsufficientDataError(RuntimeError):
    """Pas encore assez de mois pour séparer apprentissage et test."""


class HourlyProfileBaseline(BaseEstimator, RegressorMixin):
    """Baseline naïve : moyenne observée par heure et type de jour (ouvré ou non) sur le train."""

    def fit(self, X: pd.DataFrame, y) -> HourlyProfileBaseline:
        target = pd.Series(np.asarray(y, dtype=float), index=X.index)
        self.profile_ = target.groupby([X["hr"], X["workingday"]]).mean()
        self.mean_ = float(target.mean())
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        keys = pd.MultiIndex.from_frame(X[["hr", "workingday"]])
        return self.profile_.reindex(keys).fillna(self.mean_).to_numpy()


@dataclass
class TrainingResult:
    model: HistGradientBoostingRegressor
    params: dict[str, Any]
    train_period: tuple[str, str]
    test_period: tuple[str, str]
    n_train: int
    n_test: int
    test_metrics: dict[str, float]
    qualification_metrics: dict[str, float]
    qualification_predictions: np.ndarray
    train_seconds: float


def temporal_split(frame: pd.DataFrame, test_months: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Les `test_months` derniers mois servent de test : le modèle ne voit jamais le futur."""
    months = frame["dteday"].str[:7]
    test = sorted(months.unique())[-test_months:]
    is_test = months.isin(test)
    return frame.loc[~is_test], frame.loc[is_test]


def regression_metrics(y_true, y_pred, prefix: str = "") -> dict[str, float]:
    return {
        f"{prefix}mae": float(mean_absolute_error(y_true, y_pred)),
        f"{prefix}rmse": float(np.sqrt(mean_squared_error(y_true, y_pred))),
        f"{prefix}r2": float(r2_score(y_true, y_pred)),
    }


def evaluate(model, baseline, frame: pd.DataFrame) -> tuple[dict[str, float], np.ndarray]:
    predictions = model.predict(frame[FEATURES])
    metrics = regression_metrics(frame[TARGET], predictions)
    metrics |= regression_metrics(frame[TARGET], baseline.predict(frame[FEATURES]), prefix="baseline_")
    metrics["rows"] = float(len(frame))
    return metrics, predictions


def train(frame: pd.DataFrame, corpus: pd.DataFrame, config: dict[str, Any]) -> TrainingResult:
    """Entraîner sur les mois passés, évaluer sur le dernier mois puis sur le corpus gelé."""
    settings = config["training"]
    train_df, test_df = temporal_split(frame, int(settings["test_months"]))
    if train_df.empty:
        raise InsufficientDataError(
            f"{frame['dteday'].str[:7].nunique()} mois disponible(s) : au moins "
            f"{int(settings['test_months']) + 1} sont nécessaires."
        )

    params = dict(settings["params"])
    model = HistGradientBoostingRegressor(random_state=int(settings["seed"]), **params)
    start = time.perf_counter()
    model.fit(train_df[FEATURES], train_df[TARGET])
    seconds = time.perf_counter() - start
    baseline = HourlyProfileBaseline().fit(train_df[FEATURES], train_df[TARGET])

    test_metrics, _ = evaluate(model, baseline, test_df)
    qualification_metrics, qualification_predictions = evaluate(model, baseline, corpus)
    return TrainingResult(
        model=model,
        params=params,
        train_period=(train_df["dteday"].min(), train_df["dteday"].max()),
        test_period=(test_df["dteday"].min(), test_df["dteday"].max()),
        n_train=len(train_df),
        n_test=len(test_df),
        test_metrics=test_metrics,
        qualification_metrics=qualification_metrics,
        qualification_predictions=qualification_predictions,
        train_seconds=seconds,
    )
