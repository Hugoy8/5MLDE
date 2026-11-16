"""Acquisition : téléchargement vérifié, corpus de qualification gelé et rejeu mensuel des lots.

Les fichiers produits sont des sous-ensembles de lignes du CSV d'origine, copiées
octet pour octet : leurs empreintes ne dépendent pas de la version de pandas.
"""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from pathlib import Path
from typing import Any

import httpx

BATCH_PREFIX = "hour-"


class DataIntegrityError(RuntimeError):
    """Fichier téléchargé ou dérivé différent de l'empreinte attendue."""


def sha256_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(Path(path).read_bytes())


def paths(config: dict[str, Any]) -> dict[str, Path]:
    root = Path(config["data"]["dir"])
    return {
        "raw": root / "raw" / "hour.csv",
        "zip": root / "raw" / "bike+sharing+dataset.zip",
        "corpus": root / "qualification" / "corpus.csv",
        "landing": root / "landing",
        "processed": root / "processed",
        "rejected": root / "rejected",
        "curated": root / "curated" / "hour.csv",
        "diagnostics": root / "diagnostics",
    }


def manifest(config: dict[str, Any]) -> dict[str, Any]:
    return json.loads(Path(config["data"]["manifest"]).read_text(encoding="utf-8"))


def _check(content: bytes, expected: str, label: str) -> None:
    actual = sha256_bytes(content)
    if actual != expected:
        raise DataIntegrityError(f"{label} : empreinte {actual[:12]}… au lieu de {expected[:12]}…")


def _split_lines(content: bytes) -> tuple[bytes, list[bytes]]:
    lines = content.splitlines(keepends=True)
    return lines[0], lines[1:]


def _month(line: bytes) -> str:
    # Colonne dteday (2e champ) au format AAAA-MM-JJ.
    return line.split(b",", 2)[1][:7].decode()


def download(config: dict[str, Any], force: bool = False) -> Path:
    """Télécharger l'archive UCI, vérifier les empreintes, extraire hour.csv et le corpus gelé."""
    expected = manifest(config)
    files = paths(config)
    files["zip"].parent.mkdir(parents=True, exist_ok=True)

    if force or not files["zip"].is_file():
        response = httpx.get(config["data"]["url"], timeout=60, follow_redirects=True)
        response.raise_for_status()
        archive = response.content
        _check(archive, expected["zip_sha256"], "archive UCI")
        files["zip"].write_bytes(archive)
    archive = files["zip"].read_bytes()
    _check(archive, expected["zip_sha256"], "archive UCI")

    hour = zipfile.ZipFile(io.BytesIO(archive)).read("hour.csv")
    _check(hour, expected["hour_csv_sha256"], "hour.csv")
    files["raw"].write_bytes(hour)

    header, rows = _split_lines(hour)
    reserved = set(config["data"]["qualification_months"])
    corpus = header + b"".join(line for line in rows if _month(line) in reserved)
    _check(corpus, expected["qualification_corpus_sha256"], "corpus de qualification")
    files["corpus"].parent.mkdir(parents=True, exist_ok=True)
    files["corpus"].write_bytes(corpus)
    return files["raw"]


def _months(config: dict[str, Any]) -> tuple[bytes, dict[str, list[bytes]]]:
    files = paths(config)
    if not files["raw"].is_file():
        raise FileNotFoundError(f"{files['raw']} absent : lancer `python atelier.py download`.")
    header, rows = _split_lines(files["raw"].read_bytes())
    reserved = set(config["data"]["qualification_months"])
    months: dict[str, list[bytes]] = {}
    for line in rows:
        month = _month(line)
        if month not in reserved:
            months.setdefault(month, []).append(line)
    return header, months


def replayed_months(config: dict[str, Any]) -> set[str]:
    """Mois déjà livrés, quel que soit leur sort (en attente, traités ou rejetés)."""
    files = paths(config)
    seen = set()
    for folder in (files["landing"], files["processed"], files["rejected"]):
        for path in folder.glob(f"{BATCH_PREFIX}*.csv"):
            stem = path.stem.removeprefix(BATCH_PREFIX)
            if len(stem) == 7:  # hour-AAAA-MM.csv ; les lots corrompus portent un suffixe
                seen.add(stem)
    return seen


def replay(config: dict[str, Any], count: int = 1) -> list[Path]:
    """Simuler l'arrivée des `count` mois suivants : un fichier CSV par mois dans landing/."""
    header, months = _months(config)
    landing = paths(config)["landing"]
    landing.mkdir(parents=True, exist_ok=True)
    done = replayed_months(config)
    written = []
    for month in sorted(months):
        if len(written) == count:
            break
        if month in done:
            continue
        target = landing / f"{BATCH_PREFIX}{month}.csv"
        target.write_bytes(header + b"".join(months[month]))
        written.append(target)
    return written


def inject_bad_batch(config: dict[str, Any]) -> Path:
    """Incident contrôlé : le prochain mois, avec une humidité en pourcentage et un comptage négatif."""
    import pandas as pd

    header, months = _months(config)
    pending = sorted(set(months) - replayed_months(config))
    if not pending:
        raise RuntimeError("Tous les mois ont déjà été rejoués.")
    month = pending[0]
    frame = pd.read_csv(io.BytesIO(header + b"".join(months[month])))
    frame.loc[frame.index[:24], "hum"] = frame.loc[frame.index[:24], "hum"] * 100
    frame.loc[frame.index[30], "cnt"] = -5
    landing = paths(config)["landing"]
    landing.mkdir(parents=True, exist_ok=True)
    target = landing / f"{BATCH_PREFIX}{month}-corrupt.csv"
    frame.to_csv(target, index=False)
    return target
