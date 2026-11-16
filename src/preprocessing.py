"""Prétraitement : contrôler les valeurs, construire les features, séparer train/test dans le temps."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from src import acquisition

# casual et registered décomposent la cible (cnt = casual + registered) : les utiliser
# serait une fuite. instant et dteday servent au suivi des partitions, pas à prédire.
FEATURES = [
    "season", "yr", "mnth", "hr", "holiday", "weekday", "workingday",
    "weathersit", "temp", "atemp", "hum", "windspeed",
]  # fmt: skip
TARGET = "cnt"


class PreprocessingError(RuntimeError):
    """Valeur invalide ou historique insuffisant : le pipeline doit s'arrêter."""


@dataclass
class PreparedData:
    X_train: pd.DataFrame
    X_test: pd.DataFrame
    y_train: pd.Series
    y_test: pd.Series
    config: dict[str, Any]
    provenance: dict[str, Any]
    summary: dict[str, Any] = field(default_factory=dict)
    tracker: Any = None


def coerce_values(frame: pd.DataFrame) -> pd.DataFrame:
    """Une valeur non numérique lève une erreur : elle ne devient jamais un null silencieux."""
    clean = frame.copy()
    for column in [*FEATURES, TARGET]:
        coerced = pd.to_numeric(clean[column], errors="coerce")
        invalid = clean[column].notna() & coerced.isna()
        if invalid.any():
            examples = clean.loc[invalid, column].astype(str).unique()[:3].tolist()
            raise PreprocessingError(
                f"Colonne {column} : {int(invalid.sum())} valeur(s) non numérique(s) ({', '.join(examples)})."
            )
        clean[column] = coerced
    return clean


def build_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Features attendues par le modèle, sans la cible : mêmes colonnes à l'entraînement et à l'inférence."""
    missing = [column for column in FEATURES if column not in frame.columns]
    if missing:
        raise PreprocessingError(f"Colonne(s) indispensable(s) absente(s) : {', '.join(missing)}")
    return frame[FEATURES]


def temporal_split(frame: pd.DataFrame, test_months: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Les `test_months` derniers mois servent de test : le modèle ne voit jamais le futur."""
    months = frame["dteday"].str[:7]
    test = sorted(months.unique())[-test_months:]
    is_test = months.isin(test)
    return frame.loc[~is_test], frame.loc[is_test]


def preprocess_data(data: Any) -> PreparedData:
    """Contrôler les valeurs, retirer le corpus réservé, séparer train et test."""
    try:
        return _preprocess_data(data)
    except Exception as error:
        if data.tracker is not None:
            data.tracker.fail(f"preprocessing: {error}")
        raise


def _preprocess_data(data: Any) -> PreparedData:
    config = data.config
    test_months = int(config["training"]["test_months"])
    clean = coerce_values(data.raw)

    # Les heures du corpus de qualification ne doivent jamais servir à apprendre.
    corpus = pd.read_csv(acquisition.paths(config)["corpus"], usecols=["dteday", "hr"])
    reserved = set(zip(corpus["dteday"], corpus["hr"], strict=True))
    keys = pd.Series(list(zip(clean["dteday"], clean["hr"], strict=True)), index=clean.index)
    removed = int(keys.isin(reserved).sum())
    clean = clean.loc[~keys.isin(reserved)]

    train, test = temporal_split(clean, test_months)
    if train.empty:
        raise PreprocessingError(
            f"{clean['dteday'].str[:7].nunique()} mois disponible(s) : au moins {test_months + 1} sont "
            "nécessaires pour séparer apprentissage et test."
        )
    summary = {
        "rows": int(len(clean)),
        "reserved_rows_removed": removed,
        "n_train": int(len(train)),
        "n_test": int(len(test)),
        "train_period": [train["dteday"].min(), train["dteday"].max()],
        "test_period": [test["dteday"].min(), test["dteday"].max()],
        "features": FEATURES,
        "split": f"temporel : {test_months} dernier(s) mois en test",
    }

    tracker = data.tracker
    if tracker is not None:
        tracker.set_tags({"etape": "preprocessing"})
        tracker.log_params(
            "preprocess",
            {
                "features": FEATURES,
                "test_months": test_months,
                "n_train": summary["n_train"],
                "n_test": summary["n_test"],
                "train_period": " → ".join(summary["train_period"]),
                "test_period": " → ".join(summary["test_period"]),
            },
        )
        tracker.log_dict(
            {
                **summary,
                "instant_train_sha256": _digest(train["instant"]),
                "instant_test_sha256": _digest(test["instant"]),
                "instant_test": test["instant"].tolist(),
            },
            "preprocessing/partitions.json",
        )
        tracker.log_dataset(train[[*FEATURES, TARGET]], name="train", context="training", targets=TARGET)

    return PreparedData(
        X_train=build_features(train),
        X_test=build_features(test),
        y_train=train[TARGET],
        y_test=test[TARGET],
        config=config,
        provenance=data.provenance,
        summary=summary,
        tracker=tracker,
    )


def _digest(instants: pd.Series) -> str:
    """Empreinte stable de la liste des heures d'une partition (audit du split)."""
    return hashlib.sha256(",".join(str(v) for v in sorted(instants)).encode("utf-8")).hexdigest()
