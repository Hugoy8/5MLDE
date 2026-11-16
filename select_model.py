"""Sélectionner (ou revenir à) la version servie par l'alias champion, après vérification."""

import argparse
import json
import sys

from src import db
from src.config import load_config
from src.registry import SelectionRefused, rollback, select_version


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version")
    parser.add_argument(
        "--rollback", action="store_true", help="revenir à la version précédemment sélectionnée"
    )
    parser.add_argument("--actor", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--model", default=None)
    parser.add_argument("--config", default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    config = load_config(args.config)
    name = args.model or config["registry"]["model_name"]
    try:
        if args.rollback:
            entry = rollback(config, name, actor=args.actor, reason=args.reason, version=args.version)
        elif args.version:
            entry = select_version(
                config, name, args.version, actor=args.actor, reason=args.reason, dry_run=args.dry_run
            )
        else:
            raise SelectionRefused("--version requis hors --rollback")
    except SelectionRefused as refusal:
        sys.exit(str(refusal))
    print(json.dumps(entry, indent=2, ensure_ascii=False))
    if args.dry_run:
        print("(dry-run : alias non modifié)")
        return
    db.record(db.model_events, entry)
    print(f"Alias champion → {name} v{entry['to_version']} (précédent : {entry['from_version']})")


if __name__ == "__main__":
    main()
