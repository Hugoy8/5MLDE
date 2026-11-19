# 9. Infrastructure, configuration et reproductibilité

Fichiers : `Dockerfile`, `docker-compose.yml`, `.env.example`, `configs/pipeline.yaml`,
`pyproject.toml`, `uv.lock`, `src/config.py`.

## Dépendances maîtrisées

- **uv** gère Python 3.12 et les dépendances ; **`uv.lock`** fige la version exacte de chaque
  paquet (et de leurs dépendances). `uv sync --locked` échoue si le verrou n'est plus à jour.
- Deux groupes dans `pyproject.toml` : dépendances d'exécution (pandas, scikit-learn, GX, MLflow,
  Prefect, FastAPI, SQLAlchemy…) et groupe `dev` (pytest, ruff, locust, jupyterlab, matplotlib).
- Résultat : **mêmes versions** en local, dans l'image Docker et dans la CI.

## L'image unique (`Dockerfile`)

```text
python:3.12-slim
 + uv 0.11.19
 + uv sync --locked --no-dev        → /opt/venv (sans les outils de développement)
 + configs/, policies/, data/manifest.json, src/, api/, scripts racine
 + utilisateur non root « app » (uid 1000)
 + BIKESHARE_DATA_DIR=/data (volume)
 + GIT_COMMIT (argument de build) → tracé dans MLflow comme révision du code
```

La même image sert l'**API** (`uvicorn api.main:app`) et le **worker** (`python atelier.py serve`).
Les dépendances sont copiées avant le code : modifier le code ne réinstalle pas les paquets
(cache Docker).

## La pile Compose

### Ordre de démarrage

```mermaid
flowchart LR
    PG[(postgres)] --> PF[prefect]
    PG --> GR[grafana]
    PG --> PI[pipeline]
    ML[(mlflow)] --> PI
    PF --> PI
    PG --> API[api]
    ML --> API
    API --> LO[locust]
```

Chaque `depends_on` attend que le service précédent soit **sain** (`condition: service_healthy`),
grâce à un healthcheck par service (`pg_isready`, `/health` de MLflow, `/api/health` de Prefect,
`/health` de l'API, `/api/health` de Grafana).

### Points de configuration notables

| Élément | Choix | Raison |
|---|---|---|
| Ports | publiés sur **127.0.0.1** uniquement | rien n'est exposé au réseau local |
| MLflow | backend SQLite + `--serve-artifacts` (artefacts servis par le serveur) | les clients n'ont pas besoin d'accéder au disque de MLflow |
| Prefect | base `prefect` dans le même PostgreSQL | un service de moins |
| `MLFLOW_HTTP_REQUEST_MAX_RETRIES=2`, `TIMEOUT=30` | échouer vite si MLflow tombe | sinon le client MLflow réessaie pendant ≈ 2 min |
| `OMP_NUM_THREADS=1` (API et pipeline) | un thread OpenMP par processus | voir [08](08-charge-et-dimensionnement.md) |
| `cpus` / `mem_limit` (API) | 2 vCPU, 1 Gio par défaut | recommandation chiffrée |
| `restart: unless-stopped` | redémarrage automatique | robustesse en démo |
| 4 volumes nommés | `postgres_data`, `mlflow_data`, `bikeshare_data`, `grafana_data` | l'état survit à `docker compose down` |

## La configuration

### `configs/pipeline.yaml` (versionné)

| Clé | Valeur | Sens |
|---|---|---|
| `data.url` | URL UCI | source de l'archive |
| `data.manifest` | `../data/manifest.json` | empreintes attendues |
| `data.qualification_months` | `2012-11`, `2012-12` | corpus gelé |
| `data.bootstrap_months` | 14 | historique livré au premier démarrage |
| `training.seed`, `training.test_months` | 42, 1 | reproductibilité, taille du test interne |
| `training.params` | paramètres du modèle | voir [03](03-entrainement-et-tracabilite.md) |
| `registry.experiment`, `registry.model_name` | `bike-demand` | noms MLflow |
| `registry.policy` | `../policies/qualification-v1.json` | politique appliquée |
| `schedules.*_interval_seconds` | 120 (pipeline), 600 (rejeu) | planification Prefect |

Les chemins relatifs se résolvent **depuis le fichier de configuration**, pas depuis le dossier
courant : les commandes marchent quel que soit l'endroit d'où on les lance.

### Variables d'environnement (adresses et dimensionnement)

| Variable | Défaut | Rôle |
|---|---|---|
| `MLFLOW_TRACKING_URI` | `http://localhost:5050` (local), `http://mlflow:5000` (Docker) | serveur MLflow |
| `DATABASE_URL` | PostgreSQL local | base des traces |
| `PREFECT_API_URL` | `http://prefect:4200/api` (Docker) | serveur Prefect |
| `BIKESHARE_CONFIG` | `configs/pipeline.yaml` | autre fichier de configuration |
| `BIKESHARE_DATA_DIR` | `data/` (local), `/data` (Docker) | dossier des données |
| `BIKESHARE_SCHEDULES` | `on` | `off` : déploiements sans planification |
| `MODEL_REFRESH_SECONDS` | 30 (code), 15 (Compose) | fréquence de vérification de l'alias par l'API |
| `ALERT_WEBHOOK_URL` | vide | webhook Slack ou Discord |
| `API_WORKERS`, `API_CPUS`, `API_MEMORY`, `API_OMP_THREADS` | 2, 2, 1g, 1 | dimensionnement de l'API |
| `*_PORT` | 5432, 5050, 4200, 8000, 3000, 8089 | ports locaux |
| `POSTGRES_*`, `GRAFANA_*_PASSWORD` | identifiants de développement | à remplacer hors poste de démo |

Pour personnaliser : `cp .env.example .env`, puis modifier. **Aucun secret n'est versionné** :
`.env` est ignoré par Git ; les valeurs par défaut de Compose sont des identifiants de
développement local, publiés seulement sur 127.0.0.1.

## Ce qui n'est pas dans le dépôt (`.gitignore`)

Données téléchargées et produites (`data/*` sauf le manifeste et les deux documents), `mlruns/`,
bases SQLite, `.env`, sorties Locust, et le dossier `correction-tp1-tp3/` (référence locale
fournie par l'enseignant). Le dépôt compte 57 fichiers.

## Exécution locale sans Docker

```sh
uv python install 3.12
uv sync --locked
uv run --locked python -m pytest -q             # 46 tests, sans Docker ni réseau
uv run --locked python atelier.py download      # données dans data/
uv run --locked python atelier.py verifier
```

Avec la pile démarrée, les scripts locaux visent ses services par défaut (MLflow sur
`localhost:5050`, PostgreSQL sur `localhost:5432`) : `python main.py`, `python predict.py …`.

## Remise à zéro

```sh
docker compose stop          # arrêter en gardant l'état
docker compose down          # supprimer les conteneurs, garder les volumes
docker compose down -v       # repartir de zéro (données, runs, modèles, traces perdus)
```
