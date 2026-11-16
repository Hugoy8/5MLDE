"""Orchestration Prefect : arrivée des lots, contrôles, entraînement, publication, mise en service."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
from prefect import flow, get_run_logger, serve, task
from prefect.artifacts import create_markdown_artifact
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run

from bikeshare import data, db, registry
from bikeshare.alerts import send_alert
from bikeshare.config import load_config
from bikeshare.training import InsufficientDataError, train
from bikeshare.validation import DataValidationError, validate_frame


@task(cache_policy=NO_CACHE)
def list_pending(config: dict[str, Any]) -> list[Path]:
    return sorted(data.paths(config)["landing"].glob("*.csv"))


@task(cache_policy=NO_CACHE)
def validate_batches(config: dict[str, Any], files: list[Path]) -> list[dict[str, Any]]:
    """Valider chaque lot ; une heure déjà intégrée (ou présente dans un autre lot) est refusée."""
    curated = data.paths(config)["curated"]
    known: set[tuple[str, int]] = set()
    if curated.is_file():
        existing = pd.read_csv(curated, usecols=["dteday", "hr"])
        known = set(zip(existing["dteday"], existing["hr"], strict=True))
    reports = []
    for path in files:
        frame = pd.read_csv(path)
        report = validate_frame(frame, path.name, known_keys=known)
        reports.append(report)
        if report["success"]:
            known |= set(zip(frame["dteday"], frame["hr"], strict=True))
    return reports


@task(cache_policy=NO_CACHE)
def quarantine(config: dict[str, Any], files: list[Path], reports: list[dict[str, Any]]) -> list[str]:
    """Déplacer les lots non conformes dans rejected/ avec leur rapport ; les lots conformes attendent."""
    rejected_dir = data.paths(config)["rejected"]
    rejected_dir.mkdir(parents=True, exist_ok=True)
    moved = []
    for path, report in zip(files, reports, strict=True):
        if not report["success"]:
            shutil.move(path, rejected_dir / path.name)
            (rejected_dir / f"{path.stem}.report.json").write_text(
                json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
            )
            moved.append(path.name)
    return moved


@task(cache_policy=NO_CACHE)
def integrate(config: dict[str, Any], files: list[Path]) -> None:
    """Ajouter les lots validés au jeu courant (écriture atomique), puis les archiver."""
    files_map = data.paths(config)
    curated = files_map["curated"]
    curated.parent.mkdir(parents=True, exist_ok=True)
    frames = [pd.read_csv(curated)] if curated.is_file() else []
    frames += [pd.read_csv(path) for path in files]
    merged = pd.concat(frames, ignore_index=True).sort_values(["dteday", "hr"])
    temporary = curated.with_suffix(".tmp")
    merged.to_csv(temporary, index=False)
    temporary.replace(curated)
    files_map["processed"].mkdir(parents=True, exist_ok=True)
    for path in files:
        shutil.move(path, files_map["processed"] / path.name)


@task(cache_policy=NO_CACHE)
def validate_curated(config: dict[str, Any]) -> dict[str, Any]:
    frame = pd.read_csv(data.paths(config)["curated"])
    report = validate_frame(frame, "curated", max_rows=None)
    if not report["success"]:
        raise DataValidationError("Jeu courant non conforme : entraînement interrompu.", [report])
    return report


@task(cache_policy=NO_CACHE, retries=2, retry_delay_seconds=5)
def check_tracking() -> None:
    registry.ensure_available()


@task(cache_policy=NO_CACHE)
def train_model(config: dict[str, Any], frame: pd.DataFrame, corpus: pd.DataFrame):
    return train(frame, corpus, config)


@task(cache_policy=NO_CACHE, retries=1, retry_delay_seconds=10)
def publish_model(config, result, frame, corpus, context) -> dict[str, Any]:
    return registry.publish(result, frame, corpus, config, context)


def _on_failure(flow_obj, run, state) -> None:
    """Hook d'échec : alerte et trace de l'exécution, quelle que soit l'étape fautive."""
    message = state.message or "échec sans message"
    send_alert("pipeline", f"{run.name} : {message}", details={"flow_run_id": str(run.id)})
    db.record(
        db.pipeline_runs,
        {
            "flow_run_id": str(run.id),
            "started_at": run.start_time,
            "status": "FAILED",
            "error": message[:2000],
        },
    )


@flow(name="bike-pipeline", on_failure=[_on_failure], on_crashed=[_on_failure])
def pipeline(config_path: str | None = None) -> dict[str, Any]:
    """Contrôler les lots arrivés, les intégrer puis entraîner et publier si le snapshot a changé."""
    logger = get_run_logger()
    config = load_config(config_path)
    started_at = datetime.now(UTC)
    files = list_pending(config)
    reports: list[dict[str, Any]] = []

    if files:
        reports = validate_batches(config, files)
        if not all(report["success"] for report in reports):
            rejected = quarantine(config, files, reports)
            details = "; ".join(
                f"{r['name']} → "
                + ", ".join(
                    f"{f['expectation']}({f['column'] or ''}) x{f['unexpected_count']}" for f in r["failures"]
                )
                for r in reports
                if not r["success"]
            )
            raise DataValidationError(
                f"Lot(s) non conforme(s) mis en quarantaine : {', '.join(rejected)}. "
                f"Entraînement interrompu. {details}",
                reports,
            )
        integrate(config, files)
        logger.info("%d lot(s) intégré(s) : %s", len(files), ", ".join(p.name for p in files))

    paths = data.paths(config)
    if not paths["curated"].is_file():
        return {"status": "NO_DATA"}
    validate_curated(config)
    check_tracking()

    data_sha = data.sha256_file(paths["curated"])
    if registry.already_trained(config["registry"]["experiment"], data_sha):
        logger.info("Snapshot %s déjà entraîné : rien à faire.", data_sha[:12])
        return {"status": "UP_TO_DATE"}

    frame = pd.read_csv(paths["curated"])
    corpus = pd.read_csv(paths["corpus"])
    batches = [p.name for p in files]
    run_row = {
        "flow_run_id": flow_run.id,
        "started_at": started_at,
        "batches": batches,
        "rows_curated": len(frame),
        "data_until": frame["dteday"].max(),
    }
    try:
        result = train_model(config, frame, corpus)
    except InsufficientDataError as error:
        logger.warning("%s", error)
        db.record(db.pipeline_runs, {**run_row, "status": "SKIPPED", "error": str(error)})
        return {"status": "SKIPPED", "reason": str(error)}

    published = publish_model(
        config,
        result,
        frame,
        corpus,
        {
            "data_sha256": data_sha,
            "corpus_sha256": data.sha256_file(paths["corpus"]),
            "batches": batches,
            "flow_run_id": flow_run.id,
            "validation_reports": reports,
            "config_file": config["file"],
        },
    )
    decision = published["decision"]
    db.record(
        db.pipeline_runs,
        {
            **run_row,
            "status": "SUCCEEDED",
            "mlflow_run_id": published["run_id"],
            "model_version": published["version"],
            "test_mae": result.test_metrics["mae"],
            "qualification_mae": result.qualification_metrics["mae"],
            "baseline_mae": result.qualification_metrics["baseline_mae"],
            "decision": decision["tag"],
            "promoted": decision["promote"],
        },
    )
    if published["event"]:
        db.record(db.model_events, published["event"])

    create_markdown_artifact(
        key="bike-pipeline-decision",
        description="Décision de mise en service",
        markdown="\n".join(
            [
                f"## {published['model_name']} v{published['version']} : {decision['tag']}",
                f"- Lots intégrés : {', '.join(batches) or 'aucun'}",
                f"- MAE test interne : {result.test_metrics['mae']:.2f}",
                f"- MAE corpus de qualification : {result.qualification_metrics['mae']:.2f} "
                f"(baseline {result.qualification_metrics['baseline_mae']:.2f})",
                f"- Promue champion : {'oui' if decision['promote'] else 'non'}",
                *[
                    f"- {check['check']} : {'OK' if check['ok'] else 'KO'} ({check['detail']})"
                    for check in decision["checks"]
                ],
            ]
        ),
    )
    logger.info("Version %s : %s, promotion=%s", published["version"], decision["tag"], decision["promote"])
    return {"status": "SUCCEEDED", **published}


@flow(name="bike-replay")
def replay(count: int = 1, config_path: str | None = None) -> list[str]:
    """Simuler l'arrivée du (des) mois suivant(s) dans landing/."""
    written = [path.name for path in data.replay(load_config(config_path), count)]
    get_run_logger().info("Lots déposés : %s", ", ".join(written) or "aucun (rejeu terminé)")
    return written


def serve_deployments(config_path: str | None = None, schedules: bool = True) -> None:
    """Préparer les données puis servir les deux déploiements planifiés (processus long)."""
    config = load_config(config_path)
    data.download(config)
    if not data.replayed_months(config):
        data.replay(config, int(config["data"]["bootstrap_months"]))
    intervals = config["schedules"]
    serve(
        pipeline.to_deployment(
            name="bike-pipeline",
            concurrency_limit=1,
            parameters={"config_path": config_path},
            interval=intervals["pipeline_interval_seconds"] if schedules else None,
        ),
        replay.to_deployment(
            name="bike-replay",
            parameters={"config_path": config_path},
            interval=intervals["replay_interval_seconds"] if schedules else None,
        ),
        pause_on_shutdown=False,
    )
