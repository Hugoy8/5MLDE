"""Données synthétiques conformes au format UCI et configuration isolée par test."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from src.config import PROJECT_ROOT

COLUMNS = [
    "instant",
    "dteday",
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
    "casual",
    "registered",
    "cnt",
]


def make_hours(months: list[str], seed: int = 0) -> pd.DataFrame:
    """Heures plausibles : pics de trajets les jours ouvrés, effet de la température."""
    rng = np.random.default_rng(seed)
    frames = []
    for month in months:
        start = pd.Timestamp(f"{month}-01")
        stamps = pd.date_range(start, start + pd.offsets.MonthEnd(0) + pd.Timedelta(hours=23), freq="h")
        frame = pd.DataFrame({"stamp": stamps})
        frame["hr"] = frame["stamp"].dt.hour
        frame["mnth"] = frame["stamp"].dt.month
        frame["yr"] = frame["stamp"].dt.year - 2011
        frame["weekday"] = (frame["stamp"].dt.dayofweek + 1) % 7
        frame["holiday"] = 0
        frame["workingday"] = (~frame["weekday"].isin([0, 6])).astype(int)
        frame["season"] = (frame["mnth"] % 12) // 3 + 1
        n = len(frame)
        frame["weathersit"] = rng.integers(1, 4, n)
        frame["temp"] = rng.uniform(0.1, 0.9, n).round(2)
        frame["atemp"] = (frame["temp"] * 0.95).round(4)
        frame["hum"] = rng.uniform(0.2, 0.95, n).round(2)
        frame["windspeed"] = rng.uniform(0, 0.6, n).round(4)
        commute = 150 * np.exp(-((frame["hr"] - 8) ** 2) / 4) + 180 * np.exp(-((frame["hr"] - 17.5) ** 2) / 6)
        leisure = 80 * np.exp(-((frame["hr"] - 14) ** 2) / 10)
        signal = 15 + np.where(frame["workingday"] == 1, commute, leisure) * (0.5 + frame["temp"])
        frame["cnt"] = (
            np.maximum(0, signal * (1 + 0.3 * frame["yr"]) + rng.normal(0, 10, n)).round().astype(int)
        )
        frame["registered"] = (frame["cnt"] * 0.8).round().astype(int)
        frame["casual"] = frame["cnt"] - frame["registered"]
        frame["dteday"] = frame["stamp"].dt.strftime("%Y-%m-%d")
        frame["instant"] = ((frame["stamp"] - pd.Timestamp("2011-01-01")) / pd.Timedelta(hours=1)).astype(
            int
        ) + 1
        frames.append(frame[COLUMNS])
    return pd.concat(frames, ignore_index=True)


@pytest.fixture
def config_file(tmp_path: Path) -> Path:
    """Configuration du projet redirigée vers un dossier temporaire, politique permissive."""
    config = yaml.safe_load((PROJECT_ROOT / "configs" / "pipeline.yaml").read_text(encoding="utf-8"))
    config["data"]["dir"] = str(tmp_path / "data")
    config["data"]["manifest"] = str(tmp_path / "manifest.json")
    config["training"]["params"]["max_iter"] = 50
    policy = json.loads((PROJECT_ROOT / "policies" / "qualification-v1.json").read_text(encoding="utf-8"))
    policy["admitted_corpus"] = {}  # corpus synthétique : toute empreinte cohérente est admise
    rules = policy["tasks"]["regression"]
    rules["thresholds"] = {"mae": 1000.0}
    rules["baseline"]["min_gain_pct"] = -100.0
    rules["segments"]["max_relative_degradation"] = 10.0
    (tmp_path / "policy.json").write_text(json.dumps(policy), encoding="utf-8")
    config["registry"]["policy"] = str(tmp_path / "policy.json")
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return path


def write_corpus(config: dict, frame: pd.DataFrame) -> Path:
    """Corpus de qualification synthétique et manifeste portant son empreinte."""
    from src import acquisition

    path = acquisition.paths(config)["corpus"]
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False)
    Path(config["data"]["manifest"]).write_text(
        json.dumps({"qualification_corpus_sha256": acquisition.sha256_file(path)}), encoding="utf-8"
    )
    return path
