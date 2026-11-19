"""Orchestration Prefect : les quatre fonctions mères décorées en tâches, puis qualification et sélection.

Les frontières métier restent celles de `main.py` ; Prefect ajoute la planification,
les reprises sur panne du suivi, le suivi des exécutions et les alertes d'échec.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from prefect import flow, get_client, get_run_logger, serve, task
from prefect.artifacts import create_markdown_artifact
from prefect.cache_policies import NO_CACHE
from prefect.client.schemas.filters import (
    DeploymentFilter,
    DeploymentFilterName,
    FlowRunFilter,
    FlowRunFilterState,
    FlowRunFilterStateType,
)
from prefect.client.schemas.objects import StateType
from prefect.runtime import flow_run
from prefect.states import Crashed

from src import acquisition, db, registry, tracking
from src.alerts import send_alert
from src.config import load_config
from src.evaluation import evaluate_models
from src.ingestion import load_data
from src.preprocessing import preprocess_data
from src.tracking import TrackingError
from src.training import train_models

LOGGER = logging.getLogger(__name__)


def _tracking_unavailable(task_obj, task_run, state) -> bool:
    """Seule une panne du suivi est réessayée ; un lot invalide échoue immédiatement."""
    return isinstance(state.result(raise_on_failure=False), TrackingError)


ingest = task(
    load_data,
    name="ingestion",
    cache_policy=NO_CACHE,
    retries=2,
    retry_delay_seconds=5,
    retry_condition_fn=_tracking_unavailable,
)
preprocess = task(preprocess_data, name="pretraitement", cache_policy=NO_CACHE)
train = task(train_models, name="entrainement", cache_policy=NO_CACHE)
evaluate = task(evaluate_models, name="evaluation", cache_policy=NO_CACHE)
qualify = task(
    registry.qualify_version, name="qualification", cache_policy=NO_CACHE, retries=2, retry_delay_seconds=5
)


@task(
    name="selection",
    cache_policy=NO_CACHE,
    retries=2,
    retry_delay_seconds=5,
    retry_condition_fn=_tracking_unavailable,
)
def select(config: dict[str, Any], name: str, version: str) -> dict[str, Any]:
    """Règle de mise en service : un candidat qualifié remplace le champion s'il l'améliore assez."""
    try:
        entry = registry.select_version(
            config, name, version, actor="pipeline", reason="sélection automatique selon la politique"
        )
    except registry.SelectionRefused as refusal:
        return {"promoted": False, "reason": str(refusal)}
    db.record(db.model_events, entry)
    return {"promoted": True, "reason": entry["reason"], "entry": entry}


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
    """Ingestion → prétraitement → entraînement → évaluation, puis qualification et sélection."""
    logger = get_run_logger()
    started_at = datetime.now(UTC)
    data = ingest(config_path)
    if data.up_to_date:
        logger.info("Aucun lot reçu et snapshot déjà entraîné : rien à faire.")
        return {"status": "UP_TO_DATE"}

    prepared = preprocess(data)
    trained = train(prepared)
    report = evaluate(trained)
    qualification = qualify(data.config, report.model_name, report.version)
    decision = qualification["decision"]
    selection = (
        select(data.config, report.model_name, report.version)
        if decision["qualified"]
        else {"promoted": False, "reason": "version non qualifiée"}
    )

    validation = report.metrics["validation"]
    db.record(
        db.pipeline_runs,
        {
            "flow_run_id": flow_run.id,
            "started_at": started_at,
            "status": "SUCCEEDED",
            "batches": data.provenance["batches"],
            "rows_curated": data.provenance["rows"],
            "data_until": data.raw["dteday"].max(),
            "mlflow_run_id": report.run_id,
            "model_version": report.version,
            "test_mae": report.metrics["test"]["mae"],
            "qualification_mae": validation["mae"],
            "baseline_mae": validation["baseline_mae"],
            "decision": decision["tag"],
            "promoted": selection["promoted"],
        },
    )
    create_markdown_artifact(
        key="bike-pipeline-decision",
        description="Décision de qualification et de sélection",
        markdown="\n".join(
            [
                f"## {report.model_name} v{report.version} : {decision['tag']}",
                f"- Lots intégrés : {', '.join(data.provenance['batches']) or 'aucun'}",
                f"- MAE test interne : {report.metrics['test']['mae']:.2f}",
                f"- MAE corpus de qualification : {validation['mae']:.2f} "
                f"(baseline {validation['baseline_mae']:.2f})",
                f"- Sélection : {'champion' if selection['promoted'] else 'alias inchangé'} "
                f"({selection['reason']})",
                *[
                    f"- {c['controle']} : {'OK' if c['ok'] else 'KO'} ({c['detail']})"
                    for c in decision["controls"]
                ],
            ]
        ),
    )
    logger.info("Version %s : %s, sélection=%s", report.version, decision["tag"], selection["promoted"])
    return {"status": "SUCCEEDED", "version": report.version, "decision": decision, "selection": selection}


@flow(name="bike-replay")
def replay(count: int = 1, config_path: str | None = None) -> list[str]:
    """Simuler l'arrivée du (des) mois suivant(s) dans landing/."""
    written = [path.name for path in acquisition.replay(load_config(config_path), count)]
    get_run_logger().info("Lots déposés : %s", ", ".join(written) or "aucun (rejeu terminé)")
    return written


def recover_orphan_runs(config: dict[str, Any]) -> list[str]:
    """Au démarrage du worker, clore les exécutions qu'un arrêt brutal a laissées actives.

    Ce worker est le seul à servir bike-pipeline : un run encore RUNNING à son démarrage
    vient d'un plantage (OOM, conteneur tué, redémarrage de Docker). Sans reprise, il
    garderait l'unique place de concurrence et bloquerait tous les passages suivants.
    """
    message = "worker arrêté pendant l'exécution : run orphelin clos au redémarrage"
    with get_client(sync_client=True) as client:
        orphans = client.read_flow_runs(
            flow_run_filter=FlowRunFilter(
                state=FlowRunFilterState(
                    type=FlowRunFilterStateType(
                        any_=[StateType.PENDING, StateType.RUNNING, StateType.CANCELLING]
                    )
                )
            ),
            deployment_filter=DeploymentFilter(name=DeploymentFilterName(any_=["bike-pipeline"])),
        )
        for run in orphans:
            state = Crashed(message=message)
            client.set_flow_run_state(run.id, state)
            _on_failure(pipeline, run, state)  # alerte et trace, comme un échec ordinaire
    if orphans:
        # Le run MLflow ouvert par l'ingestion du run tué ne sera jamais clos autrement.
        try:
            mlflow_client = tracking.client()
            experiment = mlflow_client.get_experiment_by_name(config["registry"]["experiment"])
            for run in mlflow_client.search_runs([experiment.experiment_id], "attributes.status = 'RUNNING'"):
                mlflow_client.set_terminated(run.info.run_id, status="KILLED")
        except Exception as error:  # noqa: BLE001 - la reprise Prefect prime sur le ménage MLflow
            LOGGER.warning("Runs MLflow orphelins non clos : %s", error)
    return [run.name for run in orphans]


def serve_deployments(config_path: str | None = None, schedules: bool = True) -> None:
    """Préparer les données puis servir les deux déploiements (processus long)."""
    config = load_config(config_path)
    recover_orphan_runs(config)
    acquisition.download(config)
    if not acquisition.replayed_months(config):
        acquisition.replay(config, int(config["data"]["bootstrap_months"]))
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
