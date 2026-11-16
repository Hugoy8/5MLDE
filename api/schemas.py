"""Contrat d'entrée et de sortie de l'API de prédiction."""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

EXAMPLE = {
    "season": 3,
    "yr": 1,
    "mnth": 7,
    "hr": 17,
    "holiday": 0,
    "weekday": 3,
    "workingday": 1,
    "weathersit": 1,
    "temp": 0.74,
    "atemp": 0.68,
    "hum": 0.45,
    "windspeed": 0.19,
}


class HourFeatures(BaseModel):
    """Conditions d'une heure, codées comme dans le jeu UCI (météo normalisée entre 0 et 1)."""

    model_config = ConfigDict(extra="forbid", strict=True, json_schema_extra={"examples": [EXAMPLE]})

    season: int = Field(ge=1, le=4, description="saison, codage UCI de 1 à 4")
    yr: int = Field(ge=0, le=1, description="0 = 2011, 1 = 2012")
    mnth: int = Field(ge=1, le=12)
    hr: int = Field(ge=0, le=23)
    holiday: int = Field(ge=0, le=1)
    weekday: int = Field(ge=0, le=6, description="0 = dimanche")
    workingday: int = Field(ge=0, le=1)
    weathersit: int = Field(ge=1, le=4, description="1 dégagé … 4 fortes intempéries")
    temp: float = Field(ge=0, le=1, description="température / 41 °C")
    atemp: float = Field(ge=0, le=1, description="température ressentie / 50 °C")
    hum: float = Field(ge=0, le=1, description="humidité / 100")
    windspeed: float = Field(ge=0, le=1, description="vent / 67")

    @model_validator(mode="after")
    def coherent_workingday(self) -> HourFeatures:
        expected = int(self.holiday == 0 and self.weekday not in (0, 6))
        if self.workingday != expected:
            raise ValueError(
                f"workingday doit valoir {expected} pour holiday={self.holiday}, weekday={self.weekday}"
            )
        return self


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instances: list[HourFeatures] = Field(min_length=1, max_length=1000)


class Prediction(BaseModel):
    prediction_id: str
    predicted_cnt: float


class PredictionResponse(Prediction):
    model_name: str
    model_version: str


class BatchResponse(BaseModel):
    model_name: str
    model_version: str
    predictions: list[Prediction]


class FeedbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    prediction_id: UUID
    actual_cnt: int = Field(ge=0, description="nombre de locations réellement observé")
