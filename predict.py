"""Prédiction par lot depuis un CSV, avec une version du registre (sans réentraînement)."""

import argparse

import mlflow.sklearn
import pandas as pd
from pydantic import TypeAdapter

from api.schemas import HourFeatures
from src import tracking
from src.config import load_config
from src.preprocessing import FEATURES


def predict(input_csv: str, output_csv: str, model_uri: str) -> pd.DataFrame:
    frame = pd.read_csv(input_csv)
    # Même contrat d'entrée que l'API : types, plages et cohérence du calendrier.
    rows = TypeAdapter(list[HourFeatures]).validate_python(frame[FEATURES].to_dict("records"), strict=False)
    tracking.client()
    model = mlflow.sklearn.load_model(model_uri)
    features = pd.DataFrame([row.model_dump() for row in rows])[FEATURES]
    output = frame.assign(predicted_cnt=model.predict(features).clip(min=0).round(2), model_uri=model_uri)
    output.to_csv(output_csv, index=False)
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="CSV des heures à prédire (colonnes du jeu UCI)")
    parser.add_argument("--output", required=True)
    parser.add_argument("--model-uri", default=None, help="défaut : models:/<modèle>@champion")
    args = parser.parse_args()
    uri = args.model_uri or f"models:/{load_config()['registry']['model_name']}@champion"
    print(predict(args.input, args.output, uri).tail().to_string(index=False))
