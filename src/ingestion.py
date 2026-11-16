"""Ingestion : lire la configuration, recevoir les lots, les valider puis les intégrer.

Ordre imposé : lots déposés → validation Great Expectations → (barrière) → intégration
au snapshot courant → retour. Aucun prétraitement n'a lieu ici.
"""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from src import acquisition, tracking
from src.config import PROJECT_ROOT, load_config
from src.data_validation import ValidationError, summarize, validate_frame, write_report


class IngestionError(RuntimeError):
    """Configuration ou données absentes : rien ne peut être entraîné."""


@dataclass
class IngestedData:
    """Snapshot validé et configuration résolue, transmis au prétraitement."""

    raw: pd.DataFrame | None
    config: dict[str, Any]
    provenance: dict[str, Any] = field(default_factory=dict)
    tracker: tracking.Tracker | None = None
    up_to_date: bool = False


def load_data(config_path: str | None = None) -> IngestedData:
    """Valider les lots arrivés, les intégrer au snapshot et ouvrir le run de suivi."""
    config = load_config(config_path)
    files = acquisition.paths(config)
    pending = sorted(files["landing"].glob("*.csv"))

    # Une panne de suivi bloque la publication : vérifier MLflow avant toute écriture.
    tracking.ensure_available()
    if not pending:
        if not files["curated"].is_file():
            raise IngestionError("Aucun lot reçu ni snapshot : lancer `python atelier.py replay`.")
        if tracking.already_trained(
            config["registry"]["experiment"], acquisition.sha256_file(files["curated"])
        ):
            return IngestedData(raw=None, config=config, up_to_date=True)

    tracker = tracking.start_tracking(
        config,
        tags={"workflow": "replay", "etape": "ingestion", "batches": ",".join(p.name for p in pending)},
    )
    try:
        report = _validate_batches(files, pending)
        path = write_report(
            report, files["diagnostics"], "validation-ok" if report["success"] else "validation-rejet"
        )
        tracker.log_dict(report, "validation/batches.json")
        if not report["success"]:
            rejected = _quarantine(files, pending, report)
            raise ValidationError(
                f"Lot(s) non conforme(s) mis en quarantaine : {', '.join(rejected)}. "
                "Entraînement interrompu. "
                + " | ".join(f"{b['name']} → {summarize(b)}" for b in report["batches"] if not b["success"])
                + f". Rapport : {path}",
                report,
            )

        frame = _integrate(files, pending)
        snapshot = validate_frame(frame, "snapshot", max_rows=None)
        tracker.log_dict(snapshot, "validation/snapshot.json")
        if not snapshot["success"]:
            raise ValidationError(f"Snapshot non conforme : {summarize(snapshot)}", snapshot)

        snapshot_sha256 = acquisition.sha256_file(files["curated"])
        months = frame["dteday"].str[:7]
        provenance = {
            "source": config["data"]["url"],
            "snapshot": str(files["curated"]),
            "snapshot_sha256": snapshot_sha256,
            "rows": int(len(frame)),
            "months": [months.min(), months.max()],
            "batches": [p.name for p in pending],
            "python": platform.python_version(),
            # Dans l'image Docker, sans dépôt Git, la révision vient de l'argument de build.
            "git_revision": _git(["rev-parse", "HEAD"]) or os.environ.get("GIT_COMMIT"),
            "dirty_worktree": bool(_git(["status", "--porcelain"])),
        }
        tracker.set_tags(
            {
                "data.snapshot_sha256": snapshot_sha256,
                "data.until": frame["dteday"].max(),
                "code.git_revision": provenance["git_revision"] or "inconnu",
                "code.dirty_worktree": provenance["dirty_worktree"],
                "python": provenance["python"],
            }
        )
        tracker.log_params(
            "data",
            {
                "snapshot_sha256": snapshot_sha256,
                "rows": len(frame),
                "first_month": months.min(),
                "last_month": months.max(),
                "batches": len(pending),
            },
        )
        tracker.log_artifact(files["curated"], artifact_path="donnees")
        tracker.log_dict(
            {k: str(v) if isinstance(v, Path) else v for k, v in config.items()},
            "config/configuration-resolue.json",
        )
        return IngestedData(raw=frame, config=config, provenance=provenance, tracker=tracker)
    except Exception as error:
        tracker.fail(f"ingestion: {error}")
        raise


def _validate_batches(files: dict[str, Path], pending: list[Path]) -> dict[str, Any]:
    """Valider chaque lot ; une heure déjà intégrée, ou présente dans un autre lot, est refusée."""
    known: set[tuple[str, int]] = set()
    if files["curated"].is_file():
        existing = pd.read_csv(files["curated"], usecols=["dteday", "hr"])
        known = set(zip(existing["dteday"], existing["hr"], strict=True))
    batches = []
    for path in pending:
        frame = pd.read_csv(path)
        outcome = validate_frame(frame, path.name, known_keys=known)
        batches.append(outcome)
        if outcome["success"]:
            known |= set(zip(frame["dteday"], frame["hr"], strict=True))
    return {"success": all(b["success"] for b in batches), "batches": batches}


def _quarantine(files: dict[str, Path], pending: list[Path], report: dict[str, Any]) -> list[str]:
    """Déplacer les lots non conformes dans rejected/ avec leur rapport ; les lots conformes attendent."""
    files["rejected"].mkdir(parents=True, exist_ok=True)
    moved = []
    for path, outcome in zip(pending, report["batches"], strict=True):
        if not outcome["success"]:
            shutil.move(path, files["rejected"] / path.name)
            write_report(outcome, files["rejected"], path.stem)
            moved.append(path.name)
    return moved


def _integrate(files: dict[str, Path], pending: list[Path]) -> pd.DataFrame:
    """Ajouter les lots validés au snapshot (écriture atomique), puis les archiver."""
    curated = files["curated"]
    curated.parent.mkdir(parents=True, exist_ok=True)
    frames = [pd.read_csv(curated)] if curated.is_file() else []
    frames += [pd.read_csv(path) for path in pending]
    merged = pd.concat(frames, ignore_index=True).sort_values(["dteday", "hr"], ignore_index=True)
    if pending:
        temporary = curated.with_suffix(".tmp")
        merged.to_csv(temporary, index=False)
        temporary.replace(curated)
        files["processed"].mkdir(parents=True, exist_ok=True)
        for path in pending:
            shutil.move(path, files["processed"] / path.name)
    return merged


def _git(args: list[str]) -> str | None:
    """Commande Git lancée depuis le projet ; None si Git ou le dépôt est absent (image Docker)."""
    try:
        return subprocess.run(
            ["git", *args], cwd=PROJECT_ROOT, capture_output=True, text=True, check=True, timeout=20
        ).stdout.strip()
    except Exception:  # noqa: BLE001
        return None
