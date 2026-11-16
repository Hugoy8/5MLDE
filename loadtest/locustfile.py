"""Charge réaliste : prédictions unitaires et par lot, retours terrain et quelques entrées invalides.

Les entrées viennent du corpus de qualification (heures réelles) ; le vrai `cnt`
est renvoyé en feedback pour alimenter la MAE en ligne du dashboard.
"""

import csv
import os
import random

from locust import HttpUser, between, task

FLOATS = ["temp", "atemp", "hum", "windspeed"]
INTEGERS = ["season", "yr", "mnth", "hr", "holiday", "weekday", "workingday", "weathersit"]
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


def load_rows() -> list[tuple[dict, int | None]]:
    try:
        with open(os.environ.get("CORPUS_PATH", "data/qualification/corpus.csv"), encoding="utf-8") as handle:
            return [
                ({**{k: int(r[k]) for k in INTEGERS}, **{k: float(r[k]) for k in FLOATS}}, int(r["cnt"]))
                for r in csv.DictReader(handle)
            ]
    except FileNotFoundError:
        return [(EXAMPLE, None)]


ROWS = load_rows()
FEEDBACK_RATE = float(os.environ.get("FEEDBACK_RATE", "0.3"))


class ApiUser(HttpUser):
    # ≈ 1 requête par seconde et par utilisateur : le nombre d'utilisateurs fixe le débit visé.
    wait_time = between(0.5, 1.5)

    @task(8)
    def predict(self):
        features, actual = random.choice(ROWS)
        response = self.client.post("/predict", json=features)
        if response.ok and actual is not None and random.random() < FEEDBACK_RATE:
            self.client.post(
                "/feedback", json={"prediction_id": response.json()["prediction_id"], "actual_cnt": actual}
            )

    @task(1)
    def predict_batch(self):
        self.client.post("/predict/batch", json={"instances": [random.choice(ROWS)[0] for _ in range(24)]})

    @task(1)
    def invalid_input(self):
        features = {**random.choice(ROWS)[0], "hum": 1.7}
        with self.client.post(
            "/predict", json=features, catch_response=True, name="/predict [invalide]"
        ) as r:
            if r.status_code == 422:
                r.success()
            else:
                r.failure(f"422 attendu, reçu {r.status_code}")
