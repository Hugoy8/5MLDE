"""Suivi MLflow : module technique appelé par les étapes métier."""

from __future__ import annotations

import json
import os
import pathlib
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.metadata import version as package_version
from typing import Any

os.environ.setdefault("MLFLOW_SUPPRESS_PRINTING_URL_TO_STDOUT", "true")
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

from src.config import tracking_uri  # noqa: E402

# Format skops (pas de pickle arbitraire au chargement) : seul le type interne des arbres
# de HistGradientBoosting doit être déclaré de confiance.
SKOPS_TRUSTED_TYPES = ["sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"]
REQUIREMENTS = ("mlflow", "scikit-learn", "numpy", "pandas", "scipy", "skops")


class TrackingError(RuntimeError):
    """Serveur de suivi indisponible ou écriture refusée : le workflow doit échouer."""


@dataclass
class Tracker:
    run_id: str
    experiment_id: str
    experiment_name: str
    tracking_uri: str
    client: MlflowClient
    model_uris: dict[str, str] = field(default_factory=dict)

    def log_params(self, prefix: str, values: dict[str, Any]) -> None:
        flat = {f"{prefix}.{k}": _scalar(v) for k, v in values.items() if v is not None}
        try:
            self.client.log_batch(
                run_id=self.run_id, params=[mlflow.entities.Param(k, str(v)) for k, v in flat.items()]
            )
        except Exception as error:  # noqa: BLE001 - remonté comme erreur explicite
            raise TrackingError(f"MLflow : écriture de paramètres impossible ({error}).") from error

    def log_metrics(self, values: dict[str, Any]) -> None:
        clean = {k: float(v) for k, v in values.items() if _finite(v)}
        if not clean:
            return
        timestamp = int(time.time() * 1000)
        try:
            self.client.log_batch(
                run_id=self.run_id,
                metrics=[mlflow.entities.Metric(k, v, timestamp, 0) for k, v in clean.items()],
            )
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : écriture de métriques impossible ({error}).") from error

    def set_tags(self, values: dict[str, Any]) -> None:
        try:
            for key, value in values.items():
                self.client.set_tag(self.run_id, key, str(value))
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : écriture de tags impossible ({error}).") from error

    def log_dict(self, payload: dict[str, Any], name: str) -> None:
        try:
            self.client.log_dict(self.run_id, json.loads(json.dumps(payload, default=str)), name)
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : écriture d'artefact {name} impossible ({error}).") from error

    def log_artifact(self, path: str | pathlib.Path, artifact_path: str | None = None) -> None:
        try:
            self.client.log_artifact(self.run_id, str(path), artifact_path)
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : envoi de l'artefact {path} impossible ({error}).") from error

    def log_dataset(self, frame, name: str, context: str, targets: str | None = None) -> None:
        """`mlflow.data.from_pandas` + `log_input` : empreinte et schéma du jeu utilisé."""
        try:
            dataset = mlflow.data.from_pandas(frame, name=name, targets=targets)
            self.client.log_inputs(
                self.run_id,
                [
                    mlflow.entities.DatasetInput(
                        dataset._to_mlflow_entity(),
                        tags=[mlflow.entities.InputTag(key="mlflow.data.context", value=context)],
                    )
                ],
            )
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : enregistrement du dataset {name} impossible ({error}).") from error

    def log_model(self, model, name: str, sample: Any, registered_name: str) -> tuple[str, str]:
        """Journaliser le modèle complet, l'enregistrer et retourner (URI, numéro de version)."""
        for version in self.client.search_model_versions(f"name='{registered_name}'"):
            if version.run_id == self.run_id:  # reprise : aucune version dupliquée pour ce run
                return version.source, str(version.version)
        try:
            # `start_run(run_id=…)` : le modèle journalisé est rattaché au run ouvert par l'ingestion.
            with mlflow.start_run(run_id=self.run_id):
                info = mlflow.sklearn.log_model(
                    sk_model=model,
                    name=name,
                    input_example=sample,
                    registered_model_name=registered_name,
                    skops_trusted_types=SKOPS_TRUSTED_TYPES,
                    pip_requirements=[f"{pkg}=={package_version(pkg)}" for pkg in REQUIREMENTS],
                )
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : journalisation du modèle {name} impossible ({error}).") from error
        self.model_uris[name] = info.model_uri
        return info.model_uri, str(info.registered_model_version)

    def end(self, status: str = "FINISHED", message: str | None = None) -> None:
        try:
            self.client.set_terminated(self.run_id, status=status)
            if message:
                self.client.set_tag(self.run_id, "execution.message", message)
        except Exception as error:  # noqa: BLE001
            raise TrackingError(f"MLflow : clôture du run impossible ({error}).") from error

    def fail(self, message: str) -> None:
        """Clôture en échec : aucun run ne doit rester RUNNING après une exception gérée."""
        try:
            self.client.set_tag(self.run_id, "execution.failed_step", message[:500])
            self.client.set_terminated(self.run_id, status="FAILED")
        except Exception:  # noqa: BLE001 - on ne masque pas l'erreur d'origine
            pass


def ensure_available() -> None:
    """Échouer vite et explicitement si le serveur ne répond pas."""
    if not _healthy(tracking_uri()):
        raise TrackingError(
            f"MLflow injoignable sur {tracking_uri()} : aucun run créé, aucun modèle publié. "
            "Relancer le service (docker compose up -d mlflow) puis le pipeline."
        )


def client() -> MlflowClient:
    mlflow.set_tracking_uri(tracking_uri())
    mlflow.set_registry_uri(tracking_uri())
    return MlflowClient()


def already_trained(experiment: str, snapshot_sha256: str) -> bool:
    """Un run terminé existe déjà pour ce snapshot exact : rien à réentraîner."""
    mlflow.set_tracking_uri(tracking_uri())
    runs = mlflow.search_runs(
        experiment_names=[experiment],
        output_format="list",
        max_results=1,
        filter_string=f"tags.`data.snapshot_sha256` = '{snapshot_sha256}' and attributes.status = 'FINISHED'",
    )
    return bool(runs)


def start_tracking(config: dict[str, Any], tags: dict[str, Any] | None = None) -> Tracker:
    """Créer le run de suivi ; lever TrackingError si le serveur ne répond pas."""
    ensure_available()
    mlflow_client = client()
    experiment_name = config["registry"]["experiment"]
    experiment = mlflow_client.get_experiment_by_name(experiment_name)
    experiment_id = (
        experiment.experiment_id if experiment else mlflow_client.create_experiment(name=experiment_name)
    )
    run = mlflow_client.create_run(
        experiment_id, tags={"mlflow.runName": f"entrainement-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"}
    )
    tracker = Tracker(
        run_id=run.info.run_id,
        experiment_id=experiment_id,
        experiment_name=experiment_name,
        tracking_uri=tracking_uri(),
        client=mlflow_client,
    )
    tracker.set_tags({"source": "bikeshare", **(tags or {})})
    return tracker


def _healthy(uri: str) -> bool:
    if not uri.startswith("http"):
        return True  # magasin local (tests)
    url = uri.rstrip("/") + "/health"
    parts = urllib.parse.urlsplit(url)
    if parts.hostname == "localhost":
        url = urllib.parse.urlunsplit(parts._replace(netloc=f"127.0.0.1:{parts.port or 80}"))
    # Le Compose expose le service sur IPv4. Ne pas envoyer ce contrôle local
    # vers un proxy système ou attendre une adresse IPv6 non exposée.
    local = parts.hostname in ("localhost", "127.0.0.1", "::1")
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if local
        else urllib.request.build_opener()
    )
    for attempt in range(3):
        try:
            with opener.open(url, timeout=5) as response:
                if response.status == 200:
                    return True
        except (urllib.error.URLError, OSError, ValueError):
            pass
        if attempt < 2:
            time.sleep(1)
    return False


def _scalar(value: Any) -> str:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False)[:500]
    return str(value)


def _finite(value: Any) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return number == number and abs(number) != float("inf")
