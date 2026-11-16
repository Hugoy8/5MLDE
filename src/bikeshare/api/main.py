"""API de prédiction : sert l'alias champion du registre et trace chaque appel dans PostgreSQL."""

from __future__ import annotations

import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pandas as pd
from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import insert, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from starlette.concurrency import run_in_threadpool

from bikeshare import db, registry
from bikeshare.api.schemas import (
    BatchRequest,
    BatchResponse,
    FeedbackRequest,
    HourFeatures,
    Prediction,
    PredictionResponse,
)
from bikeshare.config import configure_logging, load_config
from bikeshare.training import FEATURES

LOGGER = logging.getLogger("bikeshare.api")
UNTRACED = {"/health", "/ready", "/docs", "/openapi.json", "/favicon.ico"}


@dataclass(frozen=True)
class LoadedModel:
    name: str
    version: str
    run_id: str
    model: Any
    loaded_at: str


class ChampionModel:
    """Modèle servi : alias `champion` chargé au démarrage puis surveillé périodiquement.

    Chaque worker Uvicorn suit l'alias de lui-même : une promotion ou un retour
    arrière est appliqué partout sans redémarrage. Si MLflow est indisponible,
    la dernière version chargée continue d'être servie.
    """

    def __init__(self, name: str, alias: str = registry.CHAMPION):
        self.name = name
        self.alias = alias
        self.current: LoadedModel | None = None
        self.last_error: str | None = None

    def refresh(self) -> None:
        try:
            registry.ensure_available()
            version = registry.client().get_model_version_by_alias(self.name, self.alias)
            if self.current is None or self.current.version != str(version.version):
                import mlflow.sklearn

                model = mlflow.sklearn.load_model(f"models:/{self.name}/{version.version}")
                self.current = LoadedModel(
                    self.name, str(version.version), version.run_id, model, datetime.now(UTC).isoformat()
                )
                LOGGER.info("Modèle %s v%s chargé", self.name, version.version)
            self.last_error = None
        except Exception as error:  # noqa: BLE001 - le service reste disponible avec l'ancienne version
            self.last_error = f"{type(error).__name__}: {error}"[:500]
            LOGGER.warning("Rafraîchissement du modèle impossible : %s", self.last_error)

    def watch(self, interval: float, stop: threading.Event) -> None:
        self.refresh()
        while not stop.wait(interval):
            self.refresh()


def create_app(champion: ChampionModel | None = None, engine: Engine | None = None) -> FastAPI:
    champion = champion or ChampionModel(load_config()["registry"]["model_name"])
    stop = threading.Event()

    def get_engine() -> Engine:
        return engine or db.get_engine()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_logging()
        interval = float(os.environ.get("MODEL_REFRESH_SECONDS", "30"))
        if interval > 0:
            threading.Thread(target=champion.watch, args=(interval, stop), daemon=True).start()
        yield
        stop.set()

    app = FastAPI(
        title="Bike demand API",
        description="Prévision du nombre de locations horaires de vélos (UCI Bike Sharing).",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.champion = champion

    @app.middleware("http")
    async def trace(request: Request, call_next):
        request.state.request_id = str(uuid4())
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception as error:  # noqa: BLE001 - toute erreur est tracée puis renvoyée en 500
            LOGGER.exception("Erreur interne")
            request.state.error = f"{type(error).__name__}: {error}"[:2000]
            response = JSONResponse(
                status_code=500, content={"error": "internal", "request_id": request.state.request_id}
            )
        latency_ms = (time.perf_counter() - start) * 1000
        version = getattr(request.state, "model_version", None)
        response.headers["X-Request-ID"] = request.state.request_id
        if version:
            response.headers["X-Model-Version"] = version
        if request.url.path not in UNTRACED:
            await run_in_threadpool(
                db.record,
                db.api_requests,
                {
                    "id": request.state.request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": response.status_code,
                    "latency_ms": latency_ms,
                    "model_version": version,
                    "n_items": getattr(request.state, "n_items", None),
                    "error": getattr(request.state, "error", None),
                },
                get_engine(),
            )
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid_input(request: Request, error: RequestValidationError) -> JSONResponse:
        details = jsonable_encoder(error.errors(), custom_encoder={Exception: str})
        request.state.error = (
            "validation: "
            + "; ".join(f"{'.'.join(str(p) for p in item['loc'])} {item['msg']}" for item in details)[:2000]
        )
        return JSONResponse(status_code=422, content={"error": "validation", "detail": details})

    def fail(request: Request, status: int, message: str) -> HTTPException:
        request.state.error = message
        return HTTPException(status_code=status, detail=message)

    def serving_model(request: Request) -> LoadedModel:
        current = champion.current
        if current is None:
            raise fail(
                request,
                503,
                "Aucun modèle champion chargé : réessayer plus tard. "
                f"Dernière erreur : {champion.last_error}",
            )
        request.state.model_version = current.version
        return current

    def predict(request: Request, items: list[HourFeatures]) -> tuple[LoadedModel, list[Prediction]]:
        current = serving_model(request)
        rows = [item.model_dump() for item in items]
        values = current.model.predict(pd.DataFrame(rows)[FEATURES]).clip(min=0)
        predictions = [
            Prediction(prediction_id=str(uuid4()), predicted_cnt=round(float(v), 2)) for v in values
        ]
        request.state.n_items = len(items)
        try:
            with get_engine().begin() as connection:
                connection.execute(
                    insert(db.predictions),
                    [
                        {
                            "id": p.prediction_id,
                            "request_id": request.state.request_id,
                            "model_name": current.name,
                            "model_version": current.version,
                            "features": row,
                            "predicted_cnt": p.predicted_cnt,
                        }
                        for p, row in zip(predictions, rows, strict=True)
                    ],
                )
        except SQLAlchemyError as error:
            # La prédiction reste servie ; l'absence de trace est visible dans les journaux.
            LOGGER.warning("Prédictions non tracées : %s", error)
        return current, predictions

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/ready")
    def ready() -> JSONResponse:
        current = champion.current
        if current is None:
            return JSONResponse(status_code=503, content={"status": "no-model", "error": champion.last_error})
        return JSONResponse(content={"status": "ready", "model_version": current.version})

    @app.get("/model")
    def model_info(request: Request) -> dict:
        current = serving_model(request)
        return {
            "name": current.name,
            "version": current.version,
            "alias": champion.alias,
            "run_id": current.run_id,
            "loaded_at": current.loaded_at,
            "last_refresh_error": champion.last_error,
        }

    @app.post("/predict", response_model=PredictionResponse)
    def predict_one(request: Request, features: HourFeatures) -> PredictionResponse:
        current, predictions = predict(request, [features])
        return PredictionResponse(
            **predictions[0].model_dump(), model_name=current.name, model_version=current.version
        )

    @app.post("/predict/batch", response_model=BatchResponse)
    def predict_batch(request: Request, batch: BatchRequest) -> BatchResponse:
        current, predictions = predict(request, batch.instances)
        return BatchResponse(model_name=current.name, model_version=current.version, predictions=predictions)

    @app.post("/feedback", status_code=201)
    def feedback(request: Request, body: FeedbackRequest) -> dict:
        prediction_id = str(body.prediction_id)
        try:
            with get_engine().begin() as connection:
                found = connection.execute(
                    select(db.predictions.c.model_version).where(db.predictions.c.id == prediction_id)
                ).first()
                if found is None:
                    raise fail(request, 404, f"Prédiction {prediction_id} inconnue")
                connection.execute(
                    insert(db.feedback).values(prediction_id=prediction_id, actual_cnt=body.actual_cnt)
                )
        except IntegrityError as error:
            raise fail(request, 409, f"Un retour existe déjà pour la prédiction {prediction_id}") from error
        except SQLAlchemyError as error:
            raise fail(request, 503, "Stockage des retours indisponible") from error
        request.state.model_version = found.model_version
        return {"prediction_id": prediction_id, "actual_cnt": body.actual_cnt, "status": "recorded"}

    return app


app = create_app()
