"""Qualifier une version du registre : rechargement, politique, tags et rapport motivé."""

import argparse
import json

from src.config import load_config
from src.registry import qualify_version


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--model", default=None, help="Nom du modèle (défaut : configuration)")
    parser.add_argument("--config", default=None)
    args = parser.parse_args()
    config = load_config(args.config)
    report = qualify_version(config, args.model or config["registry"]["model_name"], args.version)
    decision = report["decision"]
    print(json.dumps({"tag": decision["tag"], "motifs": decision["reasons"]}, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
