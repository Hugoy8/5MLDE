"""Point d'entrée `bikeshare` : données, pipeline, déploiements Prefect et registre."""

from __future__ import annotations

import argparse
import json
import logging
import sys


def main(argv: list[str] | None = None) -> None:
    try:
        _run(argv)
    except Exception as error:  # noqa: BLE001 - message lisible en sortie de commande
        print(f"Erreur : {error}", file=sys.stderr)
        sys.exit(1)


def _run(argv: list[str] | None) -> None:
    parser = argparse.ArgumentParser(prog="bikeshare", description=__doc__)
    parser.add_argument("--config", default=None, help="fichier YAML (défaut : configs/pipeline.yaml)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("download", help="télécharger et vérifier le jeu UCI")
    replay = commands.add_parser("replay", help="déposer le(s) mois suivant(s) dans data/landing")
    replay.add_argument("--count", type=int, default=1)
    commands.add_parser("inject-bad-batch", help="incident contrôlé : déposer un lot corrompu")
    commands.add_parser("run", help="exécuter le pipeline dans ce processus")
    trigger = commands.add_parser("trigger", help="déclencher le déploiement bike-pipeline et attendre")
    trigger.add_argument("--timeout", type=float, default=900)
    serve = commands.add_parser("serve", help="servir les déploiements planifiés (processus long)")
    serve.add_argument("--no-schedules", action="store_true", help="déclenchement manuel uniquement")
    for name in ("promote", "rollback"):
        command = commands.add_parser(name, help=f"{name} de l'alias champion")
        command.add_argument("--version", required=name == "promote")
        command.add_argument("--actor", required=True)
        command.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s : %(message)s")

    from bikeshare import data
    from bikeshare.config import load_config

    if args.command == "download":
        print(data.download(load_config(args.config)))
    elif args.command == "replay":
        written = data.replay(load_config(args.config), args.count)
        print("\n".join(str(p) for p in written) or "Rejeu terminé : aucun mois restant.")
    elif args.command == "inject-bad-batch":
        print(data.inject_bad_batch(load_config(args.config)))
    elif args.command == "run":
        from bikeshare.flows import pipeline

        print(json.dumps(pipeline(args.config), indent=2, ensure_ascii=False, default=str))
    elif args.command == "trigger":
        from prefect.deployments import run_deployment

        run = run_deployment("bike-pipeline/bike-pipeline", timeout=args.timeout)
        print(f"{run.name} : {run.state.type.value} — {run.state.message or ''}")
        if not run.state.is_completed():
            sys.exit(1)
    elif args.command == "serve":
        from bikeshare.flows import serve_deployments

        serve_deployments(args.config, schedules=not args.no_schedules)
    else:
        from bikeshare import db, registry

        name = load_config(args.config)["registry"]["model_name"]
        if args.command == "promote":
            registry.ensure_available()
            event = registry.set_champion(
                registry.client(),
                name,
                args.version,
                actor=args.actor,
                reason=args.reason,
                event="promotion-manuelle",
            )
        else:
            event = registry.rollback(name, actor=args.actor, reason=args.reason, version=args.version)
        db.record(db.model_events, event)
        print(json.dumps(event, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
