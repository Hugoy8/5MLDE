"""Traces du service et du pipeline dans PostgreSQL (SQLite en test), lues par Grafana."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from functools import lru_cache
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    insert,
)
from sqlalchemy.engine import Engine

from src.config import database_url

LOGGER = logging.getLogger(__name__)
metadata = MetaData()


def _now() -> datetime:
    return datetime.now(UTC)


api_requests = Table(
    "api_requests",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("created_at", DateTime(timezone=True), default=_now, index=True),
    Column("method", String(8), nullable=False),
    Column("path", String(128), nullable=False),
    Column("status_code", Integer, nullable=False),
    Column("latency_ms", Float, nullable=False),
    Column("model_version", String(16)),
    Column("n_items", Integer),
    Column("error", Text),
)

predictions = Table(
    "predictions",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("request_id", String(36), nullable=False, index=True),
    Column("created_at", DateTime(timezone=True), default=_now, index=True),
    Column("model_name", String(64), nullable=False),
    Column("model_version", String(16), nullable=False),
    Column("features", JSON, nullable=False),
    Column("predicted_cnt", Float, nullable=False),
)

feedback = Table(
    "feedback",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("prediction_id", String(36), ForeignKey("predictions.id"), nullable=False, unique=True),
    Column("created_at", DateTime(timezone=True), default=_now, index=True),
    Column("actual_cnt", Integer, nullable=False),
)

pipeline_runs = Table(
    "pipeline_runs",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("flow_run_id", String(64)),
    Column("started_at", DateTime(timezone=True)),
    Column("finished_at", DateTime(timezone=True), default=_now, index=True),
    Column("status", String(16), nullable=False),
    Column("batches", JSON),
    Column("rows_curated", Integer),
    Column("data_until", String(10)),
    Column("mlflow_run_id", String(64)),
    Column("model_version", String(16)),
    Column("test_mae", Float),
    Column("qualification_mae", Float),
    Column("baseline_mae", Float),
    Column("decision", String(32)),
    Column("promoted", Boolean),
    Column("error", Text),
)

model_events = Table(
    "model_events",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("created_at", DateTime(timezone=True), default=_now, index=True),
    Column("event", String(32), nullable=False),
    Column("model_name", String(64), nullable=False),
    Column("from_version", String(16)),
    Column("to_version", String(16), nullable=False),
    Column("actor", String(64), nullable=False),
    Column("reason", Text),
    Column("details", JSON),
)

alerts = Table(
    "alerts",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("created_at", DateTime(timezone=True), default=_now, index=True),
    Column("source", String(64), nullable=False),
    Column("severity", String(16), nullable=False),
    Column("message", Text, nullable=False),
    Column("details", JSON),
)


@lru_cache
def get_engine(url: str | None = None) -> Engine:
    """Moteur partagé par processus ; les tables sont créées au premier accès réussi."""
    url = url or database_url()
    pool = {"pool_pre_ping": True, "pool_size": 5, "max_overflow": 5} if url.startswith("postgresql") else {}
    engine = create_engine(url, **pool)
    metadata.create_all(engine)
    return engine


def record(table: Table, row: dict[str, Any], engine: Engine | None = None) -> bool:
    """Insertion best effort : l'indisponibilité du stockage des traces ne bloque pas le service."""
    try:
        with (engine or get_engine()).begin() as connection:
            connection.execute(insert(table).values(**row))
        return True
    except Exception as error:  # noqa: BLE001 - journalisé, jamais propagé
        LOGGER.warning("Trace non enregistrée dans %s : %s", table.name, error)
        return False
