"""Entraînement : ajuster le modèle et sa baseline, conserver tout le contexte."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, RegressorMixin
from sklearn.ensemble import HistGradientBoostingRegressor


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
class TrainedModels:
    model: HistGradientBoostingRegressor
    baseline: HourlyProfileBaseline
    params: dict[str, Any]
    seconds: float
    X_test: pd.DataFrame
    y_test: pd.Series
    config: dict[str, Any]
    provenance: dict[str, Any]
    summary: dict[str, Any] = field(default_factory=dict)
    tracker: Any = None


def train_models(prepared_data: Any) -> TrainedModels:
    """Entraîner le modèle et la baseline ; transmettre modèles, données de test et configuration."""
    try:
        return _train_models(prepared_data)
    except Exception as error:
        if prepared_data.tracker is not None:
            prepared_data.tracker.fail(f"training: {error}")
        raise


def _train_models(prepared: Any) -> TrainedModels:
    settings = prepared.config["training"]
    seed = int(settings["seed"])
    # Perte de Poisson : adaptée à un comptage, prédictions toujours positives.
    params = dict(settings["params"])
    model = HistGradientBoostingRegressor(random_state=seed, **params)
    start = time.perf_counter()
    model.fit(prepared.X_train, prepared.y_train)
    seconds = time.perf_counter() - start
    baseline = HourlyProfileBaseline().fit(prepared.X_train, prepared.y_train)

    if prepared.tracker is not None:
        prepared.tracker.set_tags({"etape": "training"})
        prepared.tracker.log_params("model", {"seed": seed, "type": type(model).__name__, **params})
        prepared.tracker.log_params("baseline", {"type": "moyenne par (hr, workingday)"})
        prepared.tracker.log_metrics({"train_seconds": seconds, "train_rows": len(prepared.X_train)})

    return TrainedModels(
        model=model,
        baseline=baseline,
        params=params,
        seconds=seconds,
        X_test=prepared.X_test,
        y_test=prepared.y_test,
        config=prepared.config,
        provenance=prepared.provenance,
        summary=prepared.summary,
        tracker=prepared.tracker,
    )
