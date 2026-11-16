import numpy as np
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.pool import StaticPool

from bikeshare import db
from bikeshare.api.main import ChampionModel, LoadedModel, create_app
from bikeshare.api.schemas import EXAMPLE


class ConstantModel:
    def predict(self, features):
        assert list(features.columns)[:2] == ["season", "yr"]
        return np.full(len(features), 42.0)


@pytest.fixture
def engine():
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    db.metadata.create_all(engine)
    return engine


@pytest.fixture
def champion():
    champion = ChampionModel("bike-demand")
    champion.current = LoadedModel("bike-demand", "7", "run-7", ConstantModel(), "2026-11-16T00:00:00+00:00")
    return champion


@pytest.fixture
def client(champion, engine, monkeypatch):
    monkeypatch.setenv("MODEL_REFRESH_SECONDS", "0")
    with TestClient(create_app(champion, engine)) as client:
        yield client


def rows(engine, table):
    with engine.connect() as connection:
        return [row._asdict() for row in connection.execute(select(table))]


def test_prediction_returns_version_and_is_traced(client, engine):
    response = client.post("/predict", json=EXAMPLE)
    assert response.status_code == 200
    body = response.json()
    assert body["predicted_cnt"] == 42.0 and body["model_version"] == "7"
    assert response.headers["X-Model-Version"] == "7"

    [prediction] = rows(engine, db.predictions)
    assert prediction["id"] == body["prediction_id"] and prediction["features"] == EXAMPLE
    [request] = rows(engine, db.api_requests)
    assert request["status_code"] == 200 and request["model_version"] == "7" and request["latency_ms"] > 0


@pytest.mark.parametrize(
    "payload",
    [
        {**EXAMPLE, "hum": 1.5},
        {**EXAMPLE, "hr": "17"},
        {**EXAMPLE, "workingday": 0},
        {**EXAMPLE, "casual": 3},
        {key: value for key, value in EXAMPLE.items() if key != "temp"},
    ],
)
def test_invalid_input_is_refused_and_the_error_is_traced(client, engine, payload):
    response = client.post("/predict", json=payload)
    assert response.status_code == 422 and response.json()["error"] == "validation"
    [request] = rows(engine, db.api_requests)
    assert request["status_code"] == 422 and request["error"].startswith("validation")
    assert rows(engine, db.predictions) == []


def test_batch_prediction_records_each_item(client, engine):
    response = client.post("/predict/batch", json={"instances": [EXAMPLE] * 3})
    assert response.status_code == 200 and len(response.json()["predictions"]) == 3
    assert len(rows(engine, db.predictions)) == 3
    assert rows(engine, db.api_requests)[0]["n_items"] == 3
    assert client.post("/predict/batch", json={"instances": []}).status_code == 422


def test_feedback_is_linked_to_a_known_prediction_once(client, engine):
    prediction_id = client.post("/predict", json=EXAMPLE).json()["prediction_id"]
    assert (
        client.post("/feedback", json={"prediction_id": prediction_id, "actual_cnt": 40}).status_code == 201
    )
    assert (
        client.post("/feedback", json={"prediction_id": prediction_id, "actual_cnt": 41}).status_code == 409
    )
    unknown = "00000000-0000-4000-8000-000000000000"
    assert client.post("/feedback", json={"prediction_id": unknown, "actual_cnt": 1}).status_code == 404
    assert [row["actual_cnt"] for row in rows(engine, db.feedback)] == [40]


def test_service_answers_503_without_champion(client, champion, engine):
    champion.current = None
    champion.last_error = "MLflow injoignable"
    assert client.get("/ready").status_code == 503
    response = client.post("/predict", json=EXAMPLE)
    assert response.status_code == 503 and "MLflow injoignable" in response.json()["detail"]
    assert rows(engine, db.api_requests)[0]["status_code"] == 503
    assert client.get("/health").status_code == 200


def test_unexpected_error_is_returned_as_500_and_traced(client, champion, engine):
    champion.current = LoadedModel("bike-demand", "8", "run-8", object(), "now")
    response = client.post("/predict", json=EXAMPLE)
    assert response.status_code == 500 and response.json()["request_id"]
    assert "AttributeError" in rows(engine, db.api_requests)[0]["error"]


def test_failed_refresh_keeps_serving_the_loaded_version(champion, monkeypatch):
    from bikeshare import registry

    def unavailable():
        raise registry.TrackingUnavailableError("MLflow injoignable")

    monkeypatch.setattr(registry, "ensure_available", unavailable)
    champion.refresh()
    assert champion.current.version == "7" and "injoignable" in champion.last_error
