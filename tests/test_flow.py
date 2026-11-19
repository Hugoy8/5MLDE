"""Intégration du pipeline Prefect avec un registre MLflow et une base de traces locaux (SQLite)."""

import json

import pytest
import yaml
from prefect import get_client
from prefect.states import Running
from prefect.testing.utilities import prefect_test_harness
from sqlalchemy import select

from src import acquisition, db, registry, tracking
from src.config import load_config
from src.data_validation import ValidationError
from src.flows import pipeline, recover_orphan_runs
from src.preprocessing import PreprocessingError
from tests.conftest import make_hours, write_corpus


@pytest.fixture(scope="module", autouse=True)
def prefect_backend():
    with prefect_test_harness():
        yield


@pytest.fixture
def stack(config_file, tmp_path, monkeypatch):
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'mlflow.db'}")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 'traces.db'}")
    config = load_config(config_file)
    raw = acquisition.paths(config)["raw"]
    raw.parent.mkdir(parents=True)
    make_hours(["2011-01", "2011-02", "2011-03", "2011-04", "2012-11"]).to_csv(raw, index=False)
    write_corpus(config, make_hours(["2012-11"], seed=3))
    db.get_engine.cache_clear()
    yield config, str(config_file)
    db.get_engine.cache_clear()


def table(name):
    with db.get_engine().connect() as connection:
        return [row._asdict() for row in connection.execute(select(getattr(db, name)))]


def model_name(config):
    return config["registry"]["model_name"]


def test_pipeline_publishes_qualifies_selects_then_rolls_back(stack):
    config, config_path = stack
    acquisition.replay(config, 1)
    with pytest.raises(PreprocessingError, match="mois"):
        pipeline(config_path)  # un seul mois : pas de test possible

    acquisition.replay(config, 1)
    first = pipeline(config_path)
    assert first["status"] == "SUCCEEDED" and first["selection"]["promoted"]
    assert pipeline(config_path)["status"] == "UP_TO_DATE"

    client = tracking.client()
    name = model_name(config)
    version = client.get_model_version(name, first["version"])
    assert version.tags["qualification"] == "production-ready"
    assert version.tags["qualification.policy"] == "bike-qualification@1.0.0"
    run = client.get_run(version.run_id)
    assert run.info.status == "FINISHED" and run.data.tags["reload"] == "ok"
    assert run.data.params["preprocess.test_months"] == "1" and "validation.mae" in run.data.metrics
    artifacts = {a.path for a in client.list_artifacts(version.run_id)}
    assert {"evidence", "reports", "validation", "code", "donnees", "evaluation"} <= artifacts

    acquisition.replay(config, 1)
    second = pipeline(config_path)
    assert second["decision"]["tag"] == "production-ready"
    if second["selection"]["promoted"]:
        entry = registry.rollback(config, name, actor="test", reason="retour arrière")
        assert (entry["from_version"], entry["to_version"]) == (second["version"], first["version"])
    assert str(registry.get_alias(client, name).version) == first["version"]

    assert [run["status"] for run in table("pipeline_runs")] == ["FAILED", "SUCCEEDED", "SUCCEEDED"]
    assert sorted(p.name for p in acquisition.paths(config)["processed"].iterdir()) == [
        "hour-2011-01.csv",
        "hour-2011-02.csv",
        "hour-2011-03.csv",
    ]


def test_invalid_batch_interrupts_training_and_raises_an_alert(stack):
    config, config_path = stack
    acquisition.replay(config, 2)
    corrupt = acquisition.inject_bad_batch(config)

    with pytest.raises(ValidationError, match="quarantaine"):
        pipeline(config_path)

    files = acquisition.paths(config)
    assert (files["rejected"] / corrupt.name).exists()
    assert list(files["rejected"].glob(f"{corrupt.stem}-*.json")), "rapport de rejet conservé"
    assert list(files["diagnostics"].glob("validation-rejet-*.json"))
    assert len(list(files["landing"].glob("*.csv"))) == 2, "les lots conformes attendent le prochain passage"
    assert not files["curated"].exists(), "aucune donnée intégrée, aucun entraînement"
    client = tracking.client()
    [run] = client.search_runs(
        [client.get_experiment_by_name(config["registry"]["experiment"]).experiment_id]
    )
    assert run.info.status == "FAILED" and run.data.tags["execution.failed_step"].startswith("ingestion")
    assert client.search_registered_models() == []
    [alert] = table("alerts")
    assert alert["source"] == "pipeline" and "quarantaine" in alert["message"]

    assert pipeline(config_path)["status"] == "SUCCEEDED"


def test_manual_tag_or_weaker_version_cannot_become_champion(stack, tmp_path):
    config, config_path = stack
    acquisition.replay(config, 2)
    first = pipeline(config_path)
    name = model_name(config)
    with pytest.raises(registry.SelectionRefused, match="déjà champion"):
        registry.select_version(config, name, first["version"], actor="test", reason="doublon")

    # Même politique (identifiant et version), seuil impossible : la version suivante est refusée.
    strict = json.loads(config["registry"]["policy"].read_text())
    strict["tasks"]["regression"]["thresholds"] = {"mae": 0.001}
    strict_path = tmp_path / "strict.json"
    strict_path.write_text(json.dumps(strict))
    strict_config = yaml.safe_load(open(config_path))
    strict_config["registry"]["policy"] = str(strict_path)
    strict_config_path = tmp_path / "strict.yaml"
    strict_config_path.write_text(yaml.safe_dump(strict_config))

    acquisition.replay(config, 1)
    second = pipeline(str(strict_config_path))
    assert second["decision"]["tag"] == "rejected" and not second["selection"]["promoted"]

    client = tracking.client()
    client.set_model_version_tag(name, second["version"], "qualification", "production-ready")
    with pytest.raises(registry.SelectionRefused, match="seuil.mae"):
        registry.select_version(
            load_config(strict_config_path),
            name,
            second["version"],
            actor="test",
            reason="tag saisi à la main",
        )
    assert str(registry.get_alias(client, name).version) == first["version"]


def test_unavailable_tracking_server_fails_the_run_with_an_alert(stack, monkeypatch):
    config, config_path = stack
    acquisition.replay(config, 2)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:9")

    with pytest.raises(tracking.TrackingError):
        pipeline(config_path)
    assert "MLflow injoignable" in table("alerts")[0]["message"]
    assert len(list(acquisition.paths(config)["landing"].glob("*.csv"))) == 2, "aucun lot consommé"


def test_worker_restart_closes_runs_left_active_by_a_crash(stack):
    config, _ = stack
    deployment_id = pipeline.to_deployment(name="bike-pipeline").apply()
    with get_client(sync_client=True) as client:
        orphan = client.create_flow_run_from_deployment(deployment_id)
        client.set_flow_run_state(orphan.id, Running(), force=True)  # worker tué en plein run
    mlflow_run = tracking.start_tracking(config)

    assert recover_orphan_runs(config) == [orphan.name]
    with get_client(sync_client=True) as client:
        assert client.read_flow_run(orphan.id).state.is_crashed(), "place de concurrence libérée"
    assert tracking.client().get_run(mlflow_run.run_id).info.status == "KILLED"
    assert "orphelin" in table("alerts")[0]["message"]
    assert table("pipeline_runs")[0]["status"] == "FAILED"
    assert recover_orphan_runs(config) == [], "rien à reprendre au démarrage suivant"


def test_main_chains_the_four_stages_and_predict_reloads_the_champion(stack, tmp_path):
    import main
    import predict

    config, config_path = stack
    acquisition.replay(config, 2)
    report = main.main(config_path)
    assert report.version == "1" and report.metrics["validation"]["mae"] > 0
    assert main.main(config_path) is None, "snapshot déjà entraîné : rien à refaire"

    registry.qualify_version(config, report.model_name, report.version)
    registry.select_version(config, report.model_name, report.version, actor="test", reason="premier modèle")
    hours = tmp_path / "heures.csv"
    make_hours(["2012-11"], seed=9).head(48).to_csv(hours, index=False)
    output = predict.predict(
        str(hours), str(tmp_path / "predictions.csv"), f"models:/{report.model_name}@champion"
    )
    assert len(output) == 48 and (output["predicted_cnt"] >= 0).all()

    invalid = make_hours(["2012-11"]).head(3).assign(hum=1.7)
    invalid.to_csv(hours, index=False)
    with pytest.raises(ValueError, match="hum"):
        predict.predict(str(hours), str(tmp_path / "invalide.csv"), f"models:/{report.model_name}@champion")
