"""Orchestration uniquement : la logique métier appartient aux quatre modules."""

from src.evaluation import evaluate_models
from src.ingestion import load_data
from src.preprocessing import preprocess_data
from src.training import train_models


def main(config_path=None):
    data = load_data(config_path)
    if data.up_to_date:  # aucun lot reçu, snapshot déjà entraîné
        return None
    prepared_data = preprocess_data(data)
    trained_models = train_models(prepared_data)
    return evaluate_models(trained_models)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Valider, entraîner, évaluer et publier le modèle")
    parser.add_argument(
        "--config", default=None, help="Fichier de configuration (défaut : configs/pipeline.yaml)"
    )
    report = main(parser.parse_args().config)
    print(
        "Rien à faire : snapshot déjà entraîné."
        if report is None
        else f"{report.model_name} v{report.version} publiée (run {report.run_id}), qualification en attente."
    )
