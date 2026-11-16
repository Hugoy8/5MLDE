"""Évaluation : test interne, corpus de qualification, baseline et preuves publiées dans MLflow."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

from src import acquisition
from src.config import PROJECT_ROOT
from src.preprocessing import FEATURES, TARGET, build_features

WEATHER = {1: "degage", 2: "brume", 3: "pluie_legere", 4: "intemperies"}
RELOAD_ROWS = 200


@dataclass
class EvaluationReport:
    run_id: str
    model_name: str
    version: str
    model_uri: str
    metrics: dict[str, Any]
    evidence: dict[str, Any] = field(default_factory=dict)


def regression_metrics(model, baseline, features: pd.DataFrame, target: pd.Series) -> dict[str, Any]:
    """MAE, RMSE, R² du modèle et de la baseline, avec le détail par météo."""
    predictions = model.predict(features)
    reference = baseline.predict(features)
    segments: dict[str, Any] = {}
    baseline_segments: dict[str, Any] = {}
    for code, label in WEATHER.items():
        mask = (features["weathersit"] == code).to_numpy()
        if mask.any():
            segments[label] = {
                "n": int(mask.sum()),
                "mae": float(mean_absolute_error(target[mask], predictions[mask])),
            }
            baseline_segments[label] = {
                "n": int(mask.sum()),
                "mae": float(mean_absolute_error(target[mask], reference[mask])),
            }
    return {
        "mae": float(mean_absolute_error(target, predictions)),
        "rmse": float(np.sqrt(mean_squared_error(target, predictions))),
        "r2": float(r2_score(target, predictions)),
        "baseline_mae": float(mean_absolute_error(target, reference)),
        "baseline_rmse": float(np.sqrt(mean_squared_error(target, reference))),
        "baseline_r2": float(r2_score(target, reference)),
        "n": int(len(target)),
        "mae_par_meteo": segments,
        "baseline_mae_par_meteo": baseline_segments,
    }


def qualification_corpus(config: dict[str, Any]) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Corpus gelé, haché à chaque lecture et comparé au manifeste."""
    path = acquisition.paths(config)["corpus"]
    if not path.is_file():
        raise RuntimeError(f"Corpus de qualification introuvable : {path}")
    expected = acquisition.manifest(config)["qualification_corpus_sha256"]
    actual = acquisition.sha256_file(path)
    if actual != expected:
        raise RuntimeError("Le corpus de qualification ne correspond pas à son empreinte.")
    frame = pd.read_csv(path)
    return frame, {"path": str(path), "fingerprint": actual, "rows": int(len(frame))}


def evaluate_models(trained_models: Any) -> EvaluationReport:
    """Évaluer sur le test et sur le corpus de qualification, puis publier le modèle et ses preuves."""
    try:
        return _evaluate_models(trained_models)
    except Exception as error:
        if trained_models.tracker is not None:
            trained_models.tracker.fail(f"evaluation: {error}")
        raise


def _evaluate_models(trained: Any) -> EvaluationReport:
    config = trained.config
    tracker = trained.tracker
    corpus, corpus_info = qualification_corpus(config)
    corpus_features = build_features(corpus)
    test = regression_metrics(trained.model, trained.baseline, trained.X_test, trained.y_test)
    validation = regression_metrics(trained.model, trained.baseline, corpus_features, corpus[TARGET])
    model_name = config["registry"]["model_name"]

    tracker.set_tags({"etape": "evaluation"})
    tracker.log_dataset(
        corpus[[*FEATURES, TARGET]], name="qualification", context="validation", targets=TARGET
    )
    tracker.log_metrics({f"test.{k}": v for k, v in test.items()})
    tracker.log_metrics({f"validation.{k}": v for k, v in validation.items()})
    tracker.log_dict({"test": test, "validation": validation}, "evaluation/rapport.json")
    for source in (PROJECT_ROOT / "src").glob("*.py"):
        tracker.log_artifact(source, artifact_path="code/src")
    for name in ("main.py", "pyproject.toml", "uv.lock"):
        if (PROJECT_ROOT / name).is_file():
            tracker.log_artifact(PROJECT_ROOT / name, artifact_path="code")
    tracker.log_artifact(config["file"], artifact_path="config")
    tracker.log_artifact(config["registry"]["policy"], artifact_path="config")

    uri, version = tracker.log_model(
        trained.model, "model", corpus_features.head(5), registered_name=model_name
    )
    tracker.client.set_model_version_tag(model_name, version, "qualification", "pending")

    evidence = {
        "task": "regression",
        "generated_at": datetime.now(UTC).isoformat(),
        "model_name": model_name,
        "model_version": version,
        "model_uri": uri,
        "provenance": {
            "origin": "uci-replay",
            "synthetic": False,
            "snapshot_sha256": trained.provenance.get("snapshot_sha256"),
            "run_id_mlflow": tracker.run_id,
        },
        "validation_corpus": corpus_info,
        "metrics": {"test": test, "validation": validation},
        # Baseline aplatie attendue par la politique : `mae`, segments…
        "baseline": {k[len("baseline_") :]: v for k, v in validation.items() if k.startswith("baseline_")},
        # Prédictions de référence : la qualification recharge le modèle et les compare.
        "reload_reference": {
            "rows": RELOAD_ROWS,
            "predictions": trained.model.predict(corpus_features.head(RELOAD_ROWS)).tolist(),
        },
        "training": {**trained.summary, "params": trained.params, "train_seconds": round(trained.seconds, 3)},
    }
    tracker.log_dict(json.loads(json.dumps(evidence, default=str)), "evidence/evidence.json")
    tracker.end(status="FINISHED", message="entraînement et évaluation terminés")
    return EvaluationReport(
        run_id=tracker.run_id,
        model_name=model_name,
        version=version,
        model_uri=uri,
        metrics={"test": test, "validation": validation},
        evidence=evidence,
    )
