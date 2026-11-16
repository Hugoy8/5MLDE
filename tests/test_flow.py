"""Intégration du pipeline Prefect avec un registre MLflow et une base de traces locaux (SQLite)."""

import pytest
from prefect.testing.utilities import prefect_test_harness
from sqlalchemy import select

from bikeshare import data, db, registry
from bikeshare.config import load_config
from bikeshare.flows import pipeline
from bikeshare.validation import DataValidationError
from tests.conftest import make_hours


@pytest.fixture(scope="module", autouse=True)
def prefect_backend():
    with prefect_test_harness():
        yield


@pytest.fixture
def stack(config_file, tmp_path, monkeypatch):
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'mlflow.db'}")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 'traces.db'}")
    config = load_config(config_file)
    files = data.paths(config)
    files["raw"].parent.mkdir(parents=True)
    make_hours(["2011-01", "2011-02", "2011-03", "2011-04", "2012-11"]).to_csv(files["raw"], index=False)
    files["corpus"].parent.mkdir(parents=True)
    make_hours(["2012-11"], seed=3).to_csv(files["corpus"], index=False)
    db.get_engine.cache_clear()
    yield config, config_file
    db.get_engine.cache_clear()


def table(name):
    with db.get_engine().connect() as connection:
        return [row._asdict() for row in connection.execute(select(getattr(db, name)))]


def test_pipeline_trains_publishes_promotes_then_rolls_back(stack):
    config, config_file = stack
    data.replay(config, 1)
    assert pipeline(str(config_file))["status"] == "SKIPPED", "un seul mois : pas de test possible"

    data.replay(config, 1)
    first = pipeline(str(config_file))
    assert first["status"] == "SUCCEEDED" and first["decision"]["promote"]
    assert first["reload_delta"] == 0.0
    assert pipeline(str(config_file))["status"] == "UP_TO_DATE"

    data.replay(config, 1)
    second = pipeline(str(config_file))
    client = registry.client()
    name = config["registry"]["model_name"]
    assert client.get_model_version(name, second["version"]).tags["qualification"] == "production-ready"

    if second["decision"]["promote"]:
        event = registry.rollback(name, actor="test", reason="retour arrière")
        assert (event["from_version"], event["to_version"]) == (second["version"], first["version"])
    assert str(registry.get_alias(client, name).version) == first["version"]

    runs = table("pipeline_runs")
    assert [run["status"] for run in runs] == ["SKIPPED", "SUCCEEDED", "SUCCEEDED"]
    assert runs[1]["model_version"] == first["version"] and runs[1]["promoted"]
    assert sorted(p.name for p in data.paths(config)["processed"].iterdir()) == [
        "hour-2011-01.csv",
        "hour-2011-02.csv",
        "hour-2011-03.csv",
    ]


def test_invalid_batch_interrupts_training_and_raises_an_alert(stack):
    config, config_file = stack
    data.replay(config, 2)
    corrupt = data.inject_bad_batch(config)

    with pytest.raises(DataValidationError, match="quarantaine"):
        pipeline(str(config_file))

    files = data.paths(config)
    assert (files["rejected"] / corrupt.name).exists()
    assert (files["rejected"] / f"{corrupt.stem}.report.json").exists()
    assert len(list(files["landing"].glob("*.csv"))) == 2, "les lots conformes attendent le prochain passage"
    assert not files["curated"].exists(), "aucune donnée intégrée, aucun entraînement"
    [alert] = table("alerts")
    assert alert["source"] == "pipeline" and "quarantaine" in alert["message"]
    assert [run["status"] for run in table("pipeline_runs")] == ["FAILED"]

    assert pipeline(str(config_file))["status"] == "SUCCEEDED"


def test_unavailable_tracking_server_fails_the_run_with_an_alert(stack, monkeypatch):
    config, config_file = stack
    data.replay(config, 2)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:9")

    with pytest.raises(registry.TrackingUnavailableError):
        pipeline(str(config_file))
    assert "MLflow injoignable" in table("alerts")[0]["message"]
