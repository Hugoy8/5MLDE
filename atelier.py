"""Commandes du projet : vérifier, récupérer et rejouer les données, lancer et servir le pipeline."""

import argparse
import json
import os
import sys

from src import acquisition
from src.config import configure_logging, load_config


def verify(config) -> None:
    """Contrôler l'installation : empreintes des données, versions des bibliothèques."""
    files = acquisition.paths(config)
    expected = acquisition.manifest(config)
    for label, path, key in (
        ("hour.csv", files["raw"], "hour_csv_sha256"),
        ("corpus", files["corpus"], "qualification_corpus_sha256"),
    ):
        if not path.is_file():
            raise RuntimeError(f"{path} absent : lancer `python atelier.py download`.")
        if acquisition.sha256_file(path) != expected[key]:
            raise RuntimeError(f"{label} a été modifié ou est incomplet.")
    import great_expectations
    import mlflow
    import prefect
    import sklearn

    print("Python", sys.version.split()[0], "; données et corpus vérifiés.")
    print(
        "scikit-learn",
        sklearn.__version__,
        "; GX",
        great_expectations.__version__,
        "; MLflow",
        mlflow.__version__,
        "; Prefect",
        prefect.__version__,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "commande",
        choices=["verifier", "download", "replay", "inject-bad-batch", "pipeline", "trigger", "serve"],
    )
    parser.add_argument("--count", type=int, default=1, help="replay : nombre de mois à livrer")
    parser.add_argument("--config", default=None)
    args = parser.parse_args()
    configure_logging()
    config = load_config(args.config)

    if args.commande == "verifier":
        verify(config)
    elif args.commande == "download":
        print(acquisition.download(config))
    elif args.commande == "replay":
        written = acquisition.replay(config, args.count)
        print("\n".join(str(p) for p in written) or "Rejeu terminé : aucun mois restant.")
    elif args.commande == "inject-bad-batch":
        print(acquisition.inject_bad_batch(config))
    elif args.commande == "pipeline":
        # Exécution dans ce processus : contourne la limite de concurrence du déploiement.
        from src.flows import pipeline

        print(json.dumps(pipeline(args.config), indent=2, ensure_ascii=False, default=str))
    elif args.commande == "trigger":
        from prefect.deployments import run_deployment

        run = run_deployment("bike-pipeline/bike-pipeline", timeout=900)
        print(f"{run.name} : {run.state.type.value} — {run.state.message or ''}")
        if not run.state.is_completed():
            sys.exit(1)
    else:
        from src.flows import serve_deployments

        # BIKESHARE_SCHEDULES=off : déploiements sans planification (déclenchement manuel, CI).
        serve_deployments(args.config, schedules=os.environ.get("BIKESHARE_SCHEDULES", "on") != "off")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, FileNotFoundError) as error:
        print(f"Erreur : {error}", file=sys.stderr)
        sys.exit(1)
