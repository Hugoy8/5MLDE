"""Model Registry (MLflow 3) : rechargement, qualification, sélection par alias et retour arrière.

La décision (src/qualification.py) est pure ; ce module en applique les effets dans MLflow.
"""

from __future__ import annotations

import json
import pathlib
from datetime import UTC, datetime
from typing import Any

import mlflow.sklearn
import numpy as np
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from src import tracking
from src.evaluation import qualification_corpus
from src.preprocessing import build_features
from src.qualification import decide, load_policy, policy_fingerprint

CHAMPION = "champion"
PREVIOUS = "previous-champion"


class SelectionRefused(ValueError):
    """La version demandée ne peut pas devenir champion : alias inchangé."""


def resolve_run_id(client: MlflowClient, model_name: str, version: str) -> str:
    """`run_id` du run qui a produit cette version (via le logged model associé)."""
    model_version = client.get_model_version(model_name, version)
    if model_version.run_id:
        return model_version.run_id

    source = model_version.source or ""
    if source.startswith("models:/m-"):
        logged_model_id = source.split("models:/", 1)[1].split("/", 1)[0]
        logged_model = client.get_logged_model(logged_model_id)
        run_id = getattr(logged_model, "source_run_id", None)
        if run_id:
            return run_id

    raise RuntimeError(f"Impossible de retrouver le run de {model_name} v{version} (source={source!r}).")


def get_alias(client: MlflowClient, name: str, alias: str = CHAMPION):
    try:
        return client.get_model_version_by_alias(name, alias)
    except MlflowException:
        return None


def download_evidence(client: MlflowClient, run_id: str) -> dict[str, Any]:
    local = client.download_artifacts(run_id, "evidence/evidence.json")
    evidence = json.loads(pathlib.Path(local).read_text(encoding="utf-8"))
    # Le contrôle de rechargement est produit après le run : il est journalisé
    # séparément et fusionné ici comme preuve la plus récente.
    try:
        reload_local = client.download_artifacts(run_id, "evidence/reload_check.json")
        evidence["reload_check"] = json.loads(pathlib.Path(reload_local).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 - absence = rechargement non vérifié
        pass
    return evidence


def check_reload(
    client: MlflowClient, config: dict[str, Any], name: str, version: str, evidence: dict[str, Any]
) -> dict[str, Any]:
    """Recharger la version depuis le registre et comparer aux prédictions du modèle en mémoire."""
    corpus, _ = qualification_corpus(config)
    reference = np.asarray(evidence["reload_reference"]["predictions"])
    model = mlflow.sklearn.load_model(f"models:/{name}/{version}")
    reloaded = model.predict(build_features(corpus).head(len(reference)))
    delta = float(np.max(np.abs(reloaded - reference)))
    run_id = resolve_run_id(client, name, version)
    payload = {
        "success": True,
        "max_abs_delta": delta,
        "checked_rows": int(len(reference)),
        "model_uri": f"models:/{name}/{version}",
        "run_id": run_id,
        "checked_at": datetime.now(UTC).isoformat(),
    }
    client.log_dict(run_id, payload, "evidence/reload_check.json")
    client.set_tag(run_id, "reload", "ok" if delta == 0 else f"écart {delta:.2e}")
    return payload


def qualify_version(config: dict[str, Any], name: str, version: str) -> dict[str, Any]:
    """Recharger la version, appliquer la politique et tagger la version avec un rapport motivé."""
    tracking.ensure_available()
    client = tracking.client()
    policy = load_policy(config["registry"]["policy"])
    run_id = resolve_run_id(client, name, version)
    evidence = download_evidence(client, run_id)
    evidence["reload_check"] = check_reload(client, config, name, version, evidence)
    decision = decide(evidence, policy)

    stamp = datetime.now(UTC)
    report = {
        "generated_at": stamp.isoformat(),
        "policy_id": policy["policy_id"],
        "policy_version": policy["version"],
        "policy_sha256": policy_fingerprint(policy),
        "model": name,
        "version": str(version),
        "run_id": run_id,
        "model_uri": evidence.get("model_uri"),
        "decision": decision.as_dict(),
        "evidence": {
            "validation_corpus": evidence.get("validation_corpus"),
            "reload_check": evidence.get("reload_check"),
            "metrics_validation": evidence["metrics"]["validation"],
            "baseline": evidence.get("baseline"),
        },
    }
    # Chaque évaluation est conservée dans un rapport distinct, jamais écrasé.
    report_path = f"reports/qualification-v{version}-{stamp:%Y%m%dT%H%M%S%fZ}.json"
    client.log_dict(run_id, report, report_path)
    tags = {
        "qualification": decision.tag,
        "qualification.policy": f"{policy['policy_id']}@{policy['version']}",
        "qualification.date": report["generated_at"],
        "qualification.reason": " ; ".join(decision.reasons)[:500] or "tous les contrôles satisfaits",
        "qualification.report": report_path,
    }
    for key, value in tags.items():
        client.set_model_version_tag(name, str(version), key, value)
    client.set_tag(run_id, "qualification", decision.tag)
    return report


def _primary_metric(client: MlflowClient, name: str, version: str, policy: dict[str, Any]) -> float | None:
    primary = policy["tasks"]["regression"]["primary_metric"]
    run = client.get_run(resolve_run_id(client, name, version))
    return run.data.metrics.get(f"validation.{primary}")


def select_version(
    config: dict[str, Any],
    name: str,
    version: str,
    *,
    actor: str,
    reason: str,
    rollback: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Pointer l'alias champion vers une version, après vérification des preuves et du gain."""
    tracking.ensure_available()
    client = tracking.client()
    policy = load_policy(config["registry"]["policy"])
    version = str(version)
    current = get_alias(client, name)
    if current is not None and str(current.version) == version:
        raise SelectionRefused(f"{name} v{version} est déjà champion.")

    target = client.get_model_version(name, version)
    tags = target.tags or {}
    if tags.get("qualification") != "production-ready":
        raise SelectionRefused(
            f"Refus : la version {version} n'est pas qualifiée "
            f"(qualification={tags.get('qualification')!r}, motif : {tags.get('qualification.reason')})."
        )
    expected_policy = f"{policy['policy_id']}@{policy['version']}"
    if tags.get("qualification.policy") != expected_policy:
        raise SelectionRefused(
            f"Refus : preuve produite avec la politique {tags.get('qualification.policy')!r}, "
            f"politique courante {expected_policy!r}."
        )
    # Un tag saisi à la main ne suffit pas : la décision est recalculée depuis les preuves.
    decision = decide(download_evidence(client, resolve_run_id(client, name, version)), policy)
    if decision.tag != "production-ready":
        raise SelectionRefused("Refus : " + "; ".join(decision.reasons))

    comparison: dict[str, Any] = {"candidate": version, "current": str(current.version) if current else None}
    # Un retour arrière restaure une version déjà validée : il ne se juge pas sur un gain
    # supplémentaire, sinon l'annulation d'une promotion deviendrait impossible.
    if current is not None and not rollback:
        candidate_metric = _primary_metric(client, name, version, policy)
        current_metric = _primary_metric(client, name, str(current.version), policy)
        if candidate_metric is None or current_metric is None:
            raise SelectionRefused("Refus : métrique principale absente pour comparer au champion en place.")
        improvement = (current_metric - candidate_metric) / abs(current_metric) * 100
        minimum = float(policy["champion_replacement"]["min_improvement_pct"])
        comparison.update(
            candidate_mae=candidate_metric, current_mae=current_metric, improvement_pct=round(improvement, 3)
        )
        if improvement < minimum:
            raise SelectionRefused(
                f"Refus : la version {version} n'améliore le champion v{current.version} que de "
                f"{improvement:.2f} % (minimum {minimum} %). Alias inchangé."
            )

    entry = {
        "event": "rollback" if rollback else "selection",
        "model_name": name,
        "from_version": str(current.version) if current else None,
        "to_version": version,
        "actor": actor,
        "reason": reason,
        "details": {
            "policy": expected_policy,
            "qualification_report": tags.get("qualification.report"),
            "comparison": comparison,
        },
    }
    if dry_run:
        return entry
    if current is not None:
        client.set_registered_model_alias(name, PREVIOUS, str(current.version))
    client.set_registered_model_alias(name, CHAMPION, version)
    client.set_model_version_tag(name, version, "alias.selected_at", datetime.now(UTC).isoformat())
    return entry


def rollback(
    config: dict[str, Any], name: str, *, actor: str, reason: str, version: str | None = None
) -> dict[str, Any]:
    """Revenir à la version précédemment sélectionnée (alias previous-champion) ou à une version donnée."""
    if version is None:
        previous = get_alias(tracking.client(), name, PREVIOUS)
        if previous is None:
            raise SelectionRefused("Aucune sélection précédente : retour arrière impossible.")
        version = str(previous.version)
    return select_version(config, name, version, actor=actor, reason=reason, rollback=True)
