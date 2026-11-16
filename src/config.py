"""Configuration : fichier YAML versionné, adresses des services par variables d'environnement."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "configs" / "pipeline.yaml"


def load_config(path: str | Path | None = None) -> dict[str, Any]:
    """Lire la configuration ; les chemins se résolvent depuis le fichier, pas le dossier courant."""
    config_file = Path(path or os.environ.get("BIKESHARE_CONFIG", DEFAULT_CONFIG)).resolve()
    if not config_file.is_file():
        raise FileNotFoundError(f"Fichier de configuration introuvable : {config_file}")
    config = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    base = config_file.parent
    config["file"] = config_file
    data = config["data"]
    data["dir"] = Path(os.environ.get("BIKESHARE_DATA_DIR") or base / data["dir"]).resolve()
    data["manifest"] = (base / data["manifest"]).resolve()
    config["registry"]["policy"] = (base / config["registry"]["policy"]).resolve()
    return config


def tracking_uri() -> str:
    return os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5050")


def database_url() -> str:
    return os.environ.get("DATABASE_URL", "postgresql+psycopg://bikeshare:bikeshare@localhost:5432/bikeshare")


def configure_logging() -> None:
    """Journaux du projet en INFO, bibliothèques (httpx, GX, MLflow) en WARNING."""
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    logging.getLogger("src").setLevel(logging.INFO)
    logging.getLogger("api").setLevel(logging.INFO)
