"""Registre MLflow : journalisation, qualification, promotion et retour arrière."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.metadata import version as package_version
from pathlib import Path
from typing import Any

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import httpx
import mlflow
import numpy as np
import pandas as pd
import yaml
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from bikeshare.config import tracking_uri
from bikeshare.training import FEATURES, TARGET, TrainingResult

CHAMPION = "champion"
PREVIOUS = "previous-champion"
SKOPS_TRUSTED_TYPES = ["sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"]
REQUIREMENTS = ["mlflow", "scikit-learn", "numpy", "pandas", "scipy", "skops"]


class TrackingUnavailableError(RuntimeError):
    """Serveur MLflow injoignable : aucune version ne peut être publiée."""


@dataclass
class Decision:
    checks: list[dict[str, Any]] = field(default_factory=list)
    promote: bool = False

    @property
    def qualified(self) -> bool:
        return all(check["ok"] for check in self.checks)

    @property
    def tag(self) -> str:
        return "production-ready" if self.qualified else "rejected"

    @property
    def reasons(self) -> list[str]:
        return [f"{c['check']}: {c['detail']}" for c in self.checks if not c["ok"]]

    def as_dict(self) -> dict[str, Any]:
        return {"tag": self.tag, "promote": self.promote, "checks": self.checks, "reasons": self.reasons}


def load_policy(path: str | Path) -> dict[str, Any]:
    return yaml.safe_load(Path(path).read_text(encoding="utf-8"))


def decide(
    metrics: dict[str, float], reload_delta: float, champion_mae: float | None, policy: dict[str, Any]
) -> Decision:
    """Verdict motivé : qualification absolue, puis comparaison au champion sur le même corpus."""
    decision = Decision()

    def check(name: str, ok: bool, detail: str) -> None:
        decision.checks.append({"check": name, "ok": bool(ok), "detail": detail})

    mae, r2, baseline = metrics["mae"], metrics["r2"], metrics["baseline_mae"]
    finite = all(np.isfinite([mae, r2, baseline, reload_delta]))
    check("metriques.finies", finite, "métriques et rechargement mesurés")
    if not finite:
        return decision
    gain = (baseline - mae) / baseline * 100
    check("rechargement", reload_delta <= policy["reload_tolerance"], f"écart max {reload_delta:.2e}")
    check("seuil.mae", mae <= policy["max_mae"], f"MAE {mae:.2f} (max {policy['max_mae']})")
    check("seuil.r2", r2 >= policy["min_r2"], f"R² {r2:.3f} (min {policy['min_r2']})")
    check(
        "gain.baseline",
        gain >= policy["min_gain_vs_baseline_pct"],
        f"gain {gain:.1f} % sur la baseline (min {policy['min_gain_vs_baseline_pct']} %)",
    )

    if decision.qualified:
        if champion_mae is None:
            decision.promote = True
        else:
            improvement = (champion_mae - mae) / champion_mae * 100
            decision.promote = improvement >= policy["min_improvement_vs_champion_pct"]
            decision.checks.append(
                {
                    "check": "champion",
                    "ok": True,
                    "promote": decision.promote,
                    "detail": f"amélioration {improvement:.1f} % vs champion (min "
                    f"{policy['min_improvement_vs_champion_pct']} %)",
                }
            )
    return decision


def client() -> MlflowClient:
    mlflow.set_tracking_uri(tracking_uri())
    return MlflowClient()


def ensure_available() -> None:
    """Échouer vite si le serveur ne répond pas (le client MLflow réessaie sinon plusieurs minutes)."""
    if not tracking_uri().startswith("http"):
        return  # magasin local (tests)
    try:
        httpx.get(tracking_uri().rstrip("/") + "/health", timeout=5).raise_for_status()
    except httpx.HTTPError as error:
        raise TrackingUnavailableError(f"MLflow injoignable sur {tracking_uri()} : {error}") from error


def get_alias(mlflow_client: MlflowClient, name: str, alias: str = CHAMPION):
    try:
        return mlflow_client.get_model_version_by_alias(name, alias)
    except MlflowException:
        return None


def already_trained(experiment: str, data_sha256: str) -> bool:
    """Un run terminé existe déjà pour ce snapshot exact : rien à réentraîner."""
    mlflow.set_tracking_uri(tracking_uri())
    runs = mlflow.search_runs(
        experiment_names=[experiment],
        output_format="list",
        max_results=1,
        filter_string=f"tags.data_sha256 = '{data_sha256}' and attributes.status = 'FINISHED'",
    )
    return bool(runs)


def publish(
    result: TrainingResult,
    train_frame: pd.DataFrame,
    corpus: pd.DataFrame,
    config: dict[str, Any],
    context: dict[str, Any],
) -> dict[str, Any]:
    """Journaliser le run, enregistrer la version, la qualifier et appliquer la règle de promotion.

    Tout se passe dans le run : en cas d'échec il est marqué FAILED et le snapshot
    sera réentraîné au prochain passage du pipeline.
    """
    ensure_available()
    registry = config["registry"]
    policy = load_policy(registry["policy"])
    mlflow_client = client()
    mlflow.set_experiment(registry["experiment"])
    name = registry["model_name"]

    with mlflow.start_run(run_name=f"train-{datetime.now(UTC):%Y%m%dT%H%M%S}") as run:
        mlflow.set_tags(
            {
                "data_sha256": context["data_sha256"],
                "corpus_sha256": context["corpus_sha256"],
                "batches": ",".join(context["batches"]) or "aucun",
                "prefect_flow_run_id": context.get("flow_run_id") or "local",
                "code_version": os.environ.get("GIT_COMMIT", "dev"),
                "policy": f"{policy['policy_id']}@{policy['version']}",
            }
        )
        mlflow.log_params(
            {
                **{f"model.{k}": v for k, v in result.params.items()},
                "seed": config["training"]["seed"],
                "features": ",".join(FEATURES),
                "train_period": " → ".join(result.train_period),
                "test_period": " → ".join(result.test_period),
                "n_train": result.n_train,
                "n_test": result.n_test,
            }
        )
        mlflow.log_metrics({f"test_{k}": v for k, v in result.test_metrics.items()})
        mlflow.log_metrics({f"qualification_{k}": v for k, v in result.qualification_metrics.items()})
        mlflow.log_metric("train_seconds", result.train_seconds)
        mlflow.log_input(
            mlflow.data.from_pandas(train_frame, name="curated", targets=TARGET), context="training"
        )
        mlflow.log_input(
            mlflow.data.from_pandas(corpus, name="qualification", targets=TARGET), context="validation"
        )
        mlflow.log_dict({"reports": context["validation_reports"]}, "validation/reports.json")
        mlflow.log_dict(policy, "policy/promotion.json")
        mlflow.log_artifact(str(context["config_file"]), "config")

        info = mlflow.sklearn.log_model(
            result.model,
            name="model",
            input_example=corpus[FEATURES].head(5),
            registered_model_name=name,
            # Format skops (pas de pickle arbitraire) : seul le type interne des arbres est autorisé.
            skops_trusted_types=SKOPS_TRUSTED_TYPES,
            pip_requirements=[f"{pkg}=={package_version(pkg)}" for pkg in REQUIREMENTS],
        )
        version = str(info.registered_model_version)

        reloaded = mlflow.sklearn.load_model(f"models:/{name}/{version}")
        delta = float(np.max(np.abs(reloaded.predict(corpus[FEATURES]) - result.qualification_predictions)))
        current = get_alias(mlflow_client, name)
        champion_mae = None
        if current is not None:
            champion_run = mlflow_client.get_run(current.run_id)
            if champion_run.data.tags.get("corpus_sha256") == context["corpus_sha256"]:
                champion_mae = champion_run.data.metrics.get("qualification_mae")
        decision = decide(result.qualification_metrics, delta, champion_mae, policy)

        mlflow.log_metric("reload_max_abs_delta", delta)
        mlflow.log_dict(decision.as_dict(), "decision.json")
        mlflow.set_tag("qualification", decision.tag)
        for key, value in {
            "qualification": decision.tag,
            "qualification.reasons": " ; ".join(decision.reasons)[:500] or "tous les contrôles satisfaits",
            "policy": f"{policy['policy_id']}@{policy['version']}",
            "data_sha256": context["data_sha256"],
        }.items():
            mlflow_client.set_model_version_tag(name, version, key, value)

        event = None
        if decision.promote:
            event = set_champion(
                mlflow_client,
                name,
                version,
                actor="pipeline",
                reason="promotion automatique selon la politique",
                event="promotion",
            )

    return {
        "run_id": run.info.run_id,
        "model_name": name,
        "version": version,
        "decision": decision.as_dict(),
        "reload_delta": delta,
        "champion_before": str(current.version) if current else None,
        "event": event,
    }


def set_champion(
    mlflow_client: MlflowClient, name: str, version: str, *, actor: str, reason: str, event: str
) -> dict[str, Any]:
    """Pointer l'alias champion vers une version qualifiée ; l'ancienne devient previous-champion."""
    target = mlflow_client.get_model_version(name, version)
    if target.tags.get("qualification") != "production-ready":
        raise ValueError(
            f"{name} v{version} n'est pas qualifiée "
            f"(qualification={target.tags.get('qualification')!r}) : mise en service refusée."
        )
    current = get_alias(mlflow_client, name)
    if current is not None and str(current.version) == str(version):
        raise ValueError(f"{name} v{version} est déjà champion.")
    if current is not None:
        mlflow_client.set_registered_model_alias(name, PREVIOUS, str(current.version))
    mlflow_client.set_registered_model_alias(name, CHAMPION, str(version))
    mlflow_client.set_model_version_tag(name, str(version), "selected_at", datetime.now(UTC).isoformat())
    return {
        "event": event,
        "model_name": name,
        "from_version": str(current.version) if current else None,
        "to_version": str(version),
        "actor": actor,
        "reason": reason,
    }


def rollback(name: str, *, actor: str, reason: str, version: str | None = None) -> dict[str, Any]:
    """Revenir à la version précédente (alias previous-champion) ou à une version qualifiée donnée."""
    ensure_available()
    mlflow_client = client()
    if version is None:
        previous = get_alias(mlflow_client, name, PREVIOUS)
        if previous is None:
            raise ValueError("Aucune version précédente enregistrée : retour arrière impossible.")
        version = str(previous.version)
    return set_champion(mlflow_client, name, version, actor=actor, reason=reason, event="rollback")
