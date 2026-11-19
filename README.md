# Bike sharing — industrialiser un modèle de prévision de la demande

**Auteurs** : Hugo PONTHIEUX et Adrien CZESNALOWICZ (binôme, SUPINFO).

**Dépôt** : <https://github.com/Hugoy8/5MLDE>

Projet final 5MLDE. Prévoir le **nombre de locations horaires de vélos** (`cnt`) du système
Capital Bikeshare (Washington D.C.) à partir du calendrier et de la météo, et démontrer une
chaîne MLOps complète : ingestion contrôlée, orchestration, traçabilité, mise en service par
règles, API, retours terrain, tests de charge et supervision.

Le projet reprend l'organisation de la correction des TP1 à TP3 : `main.py` enchaîne les quatre
fonctions mères (`load_data`, `preprocess_data`, `train_models`, `evaluate_models`), MLflow est
piloté par un module technique (`src/tracking.py`), la qualification est une fonction pure
(`src/qualification.py`) et la sélection une commande distincte (`select_model.py`). Les couches
des TP4 et TP5 s'ajoutent sans changer ces frontières : Prefect décore les quatre fonctions,
FastAPI sert l'alias `champion`, PostgreSQL et Grafana supervisent le tout.

Le modèle reste volontairement simple (`HistGradientBoostingRegressor`, perte de Poisson) :
l'objet du projet est la chaîne opérationnelle, ses décisions et sa reproductibilité.

- Synthèse des choix, preuves d'intégration, tests de charge, dimensionnement et limites : [docs/SYNTHESE.md](docs/SYNTHESE.md)
- Provenance, licence et rejeu des données : [data/PROVENANCE.md](data/PROVENANCE.md)
- Exploration et justification des choix de modélisation : [exploration.ipynb](exploration.ipynb)
- Guide pour comprendre le projet de bout en bout et préparer la soutenance : [docs/guide/](docs/guide/README.md)
- Scénario de démonstration en direct, depuis une pile vide : [docs/DEMONSTRATION.md](docs/DEMONSTRATION.md)

## Démarrage en une commande

Prérequis : Docker (Desktop, Colima ou Engine) avec Compose v2, Internet au premier lancement
(images et archive UCI), environ 4 Go de disque.

```sh
git clone https://github.com/Hugoy8/5MLDE.git && cd 5MLDE
docker compose up -d --build
```

Aucune donnée ni aucun secret à fournir. Au démarrage :

1. le worker télécharge l'archive UCI et vérifie ses empreintes SHA-256 ;
2. il livre l'historique initial (14 mois, janvier 2011 → février 2012) dans `landing/` ;
3. le flow `bike-pipeline` (toutes les 2 min) valide, intègre, entraîne, qualifie et sélectionne :
   **le premier modèle est servi environ 2 minutes après le démarrage des conteneurs** (compter
   4 minutes de plus au tout premier lancement, le temps de construire l'image) ;
4. le flow `bike-replay` (toutes les 10 min) livre le mois suivant, jusqu'à octobre 2012.

Git n'est pas installé dans l'image : pour que MLflow trace la révision exacte du code (tag
`code.git_revision`, `dev` par défaut), la passer au build :
`GIT_COMMIT=$(git rev-parse HEAD) docker compose up -d --build`. Les sources sont archivées dans
chaque run dans tous les cas.

| Service | URL | Rôle |
|---|---|---|
| API (Swagger) | <http://localhost:8000/docs> | prédictions en ligne et par lot, feedbacks |
| Grafana | <http://localhost:3000> | dashboard « Bike sharing — supervision MLOps » (lecture anonyme, admin/admin) |
| Prefect | <http://localhost:4200> | déploiements, exécutions, journaux, artefacts de décision |
| MLflow | <http://localhost:5050> | runs, données, code, métriques, preuves, registre et alias |
| Locust | <http://localhost:8089> | génération de charge interactive |

```sh
docker compose ps                    # état des services
docker compose logs -f pipeline      # suivre les traitements
docker compose down                  # arrêter (les volumes conservent l'état)
docker compose down -v               # repartir de zéro
```

Les ports sont publiés sur `127.0.0.1` uniquement. Pour changer un port, un mot de passe ou le
dimensionnement de l'API, copier `.env.example` en `.env` et l'adapter.

## Architecture

```mermaid
flowchart TB
    UCI[("UCI Bike Sharing<br/>archive vérifiée SHA-256")] --> Landing["data/landing<br/>lots mensuels rejoués"]
    Landing --> Prefect
    subgraph Prefect["Prefect : bike-replay et bike-pipeline planifiés"]
        I["load_data<br/>contrôles Great Expectations"] -->|conforme| P["preprocess_data"]
        P --> T["train_models"] --> E["evaluate_models"]
        E --> Q["qualification"] --> S["sélection"]
        I -->|non conforme| R["quarantaine et alerte"]
    end
    Prefect -->|runs, données, code, métriques, modèles| MLflow[("MLflow<br/>registre, tags, alias champion")]
    MLflow -->|charge le champion au démarrage<br/>puis suit l'alias| API["FastAPI<br/>/predict, /predict/batch, /feedback"]
    Locust["Locust"] -->|requêtes de test| API
    API -->|requêtes, prédictions, durées, erreurs, feedbacks| PG[("PostgreSQL")]
    Prefect -->|exécutions, sélections, alertes| PG
    PG -->|données de suivi| Grafana["Grafana"]
```

| Composant | Choix | Pourquoi |
|---|---|---|
| Dépendances | uv + `uv.lock`, Python 3.12 | installation à l'identique en local, en Docker et en CI |
| Contrôles qualité | Great Expectations + règles métier | contrat déclaratif vu en cours ; règles inter-colonnes et inter-lots |
| Orchestration | Prefect 3 (`serve`, planification, reprises, hooks) | planification et suivi sans pool de workers à opérer |
| Traçabilité | MLflow 3 (tracking, registry, tags, alias) | données, code, paramètres, métriques, preuves et versions reliés |
| Service | FastAPI + Uvicorn | validation Pydantic, OpenAPI, plusieurs workers |
| Traces | PostgreSQL (SQLAlchemy Core) | requêtes SQL pour Grafana ; base partagée avec Prefect |
| Supervision | Grafana provisionné | dashboard versionné, source de données en lecture seule |
| Charge | Locust | même scénario en interface web et en campagne scriptée |

Une seule image (`Dockerfile`) sert l'API et le worker : mêmes dépendances verrouillées, même
code, utilisateur non root.

## Données

Source : [UCI Bike Sharing Dataset](https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset),
licence CC BY 4.0, citation obligatoire (voir [data/PROVENANCE.md](data/PROVENANCE.md)). Les données
ne sont pas versionnées : elles sont téléchargées puis vérifiées contre `data/manifest.json`
(empreintes de l'archive, de `hour.csv` et du corpus de qualification).

**Rejeu.** Le jeu historique (2011-2012) est **rejoué mois par mois** : chaque lot
`hour-AAAA-MM.csv` est une copie exacte des lignes d'origine. Novembre et décembre 2012 forment
le **corpus de qualification gelé**, jamais rejoué ni appris, sur lequel toutes les versions
sont comparées.

## Pipeline

| Étape | Fonction | Ce qui est fait et tracé dans MLflow |
|---|---|---|
| Ingestion | `load_data` | vérifie MLflow, ouvre le run, valide chaque lot (schéma, plages, nulls, `(dteday, hr)` unique, `cnt = casual + registered`, calendrier, heure déjà intégrée). Lot non conforme → **quarantaine**, rapport, run `FAILED`, **aucun entraînement**. Sinon intégration atomique au snapshot, contrôle du snapshot, empreinte, provenance (Git, Python) |
| Prétraitement | `preprocess_data` | contrôle des types, retrait des heures du corpus réservé, **split temporel** (dernier mois en test), partitions empreintées |
| Entraînement | `train_models` | modèle et baseline « profil horaire » (moyenne par heure et type de jour), hyperparamètres, durée |
| Évaluation | `evaluate_models` | MAE, RMSE, R² et détail par météo sur le test et sur le corpus gelé (empreinte vérifiée), code source, `uv.lock`, configuration, politique, modèle enregistré (`qualification=pending`), preuves ; run `FINISHED` |
| Qualification | `qualify.py` | rechargement depuis le registre, décision de la politique, tags de version, rapport distinct à chaque évaluation |
| Sélection | `select_model.py` | alias `champion` si qualifiée **et** MAE améliorée d'au moins 1 % ; ancien champion → `previous-champion` |

Politique `policies/qualification-v1.json` : MAE ≤ 65, R² ≥ 0,70, gain ≥ 20 % sur la baseline,
aucune météo fréquente (≥ 90 h) moins bien prédite que par la baseline, corpus admis par son
empreinte, rechargement identique. Vocabulaire : `pending`, `production-ready`, `rejected`, `demo-only`.

Si aucun lot n'est arrivé et que le snapshot a déjà un run `FINISHED`, rien n'est refait. Prefect
réessaie l'ingestion sur panne de MLflow (jamais sur un lot invalide) ; les hooks d'échec écrivent
une alerte (table `alerts`, journal et webhook optionnel `ALERT_WEBHOOK_URL`, Slack ou Discord) et
tracent l'exécution dans `pipeline_runs`. Un worker tué en plein run (plantage, OOM) laisse son run
actif : au redémarrage, il le passe en `Crashed`, alerte et clôt le run MLflow, ce qui libère la
place de concurrence du déploiement.

## API de prédiction

L'API charge la version de l'alias `champion` au démarrage, puis surveille l'alias toutes les
15 s : une sélection ou un retour arrière s'applique sans redémarrage. Si MLflow tombe, la
version déjà chargée continue d'être servie.

| Méthode | Route | Rôle |
|---|---|---|
| POST | `/predict` | une heure → `predicted_cnt`, `prediction_id`, `model_version` |
| POST | `/predict/batch` | 1 à 1 000 heures |
| POST | `/feedback` | valeur observée d'une prédiction (201 ; 404 inconnue ; 409 doublon) |
| GET | `/model` | version servie, run MLflow, date de chargement, dernière erreur |
| GET | `/health`, `/ready` | vivacité ; disponibilité d'un modèle (503 sinon) |

```sh
curl -s localhost:8000/predict -H 'content-type: application/json' -d '{"season":3,"yr":1,"mnth":7,"hr":17,"holiday":0,"weekday":3,"workingday":1,"weathersit":1,"temp":0.74,"atemp":0.68,"hum":0.45,"windspeed":0.19}'
curl -s localhost:8000/feedback -H 'content-type: application/json' -d '{"prediction_id":"<id>","actual_cnt":580}'
```

Entrées validées strictement (types, plages, champs inconnus refusés, `workingday` cohérent avec
`holiday` et `weekday`) → 422 détaillé. Chaque appel est tracé : `api_requests` (route, statut,
durée, version, erreur), `predictions` (entrées, sortie, version) et `feedback`. Les réponses
portent `X-Model-Version` et `X-Request-ID`.

## Démonstration : nominal et incidents contrôlés

Le déroulé complet à présenter, avec ce qu'il faut montrer à chaque étape, est dans
[docs/DEMONSTRATION.md](docs/DEMONSTRATION.md). L'essentiel : les commandes s'exécutent dans le
conteneur du worker.

```sh
docker compose exec pipeline python atelier.py replay --count 2   # livrer deux mois
docker compose exec pipeline python atelier.py trigger            # exécuter bike-pipeline via Prefect

# Incident 1 : lot invalide (humidité en %, comptage négatif) → quarantaine, échec, alerte
docker compose exec pipeline python atelier.py inject-bad-batch
docker compose exec pipeline python atelier.py trigger

# Incident 2 : dépendance indisponible → échec explicite et alerte ; l'API continue de servir
docker compose stop mlflow
docker compose exec pipeline python atelier.py replay
docker compose exec pipeline python atelier.py trigger
docker compose up -d mlflow                                       # le lot attend le passage suivant

# Qualification, sélection et retour arrière (refusés pour une version non qualifiée)
docker compose exec pipeline python qualify.py --version 3
docker compose exec pipeline python select_model.py --version 3 --actor moi --reason "MAE retenue"
docker compose exec pipeline python select_model.py --rollback --actor moi --reason "régression constatée"
```

Toute la démonstration est automatisée et vérifiée par [scripts/e2e.sh](scripts/e2e.sh) sur une
pile neuve sans planification :

```sh
docker compose down -v
BIKESHARE_SCHEDULES=off docker compose up -d --build --wait
./scripts/e2e.sh
```

## Tests de charge

```sh
uv run --locked python loadtest/benchmark.py   # campagne complète (~17 min), pile démarrée
```

Le script recrée l'API pour chaque configuration (workers Uvicorn, CPU, threads OpenMP), applique
50, 150 puis 300 utilisateurs (≈ 1,2 requête/s chacun) et écrit `docs/loadtest/results.csv`.
Résultats et dimensionnement recommandé : [docs/SYNTHESE.md](docs/SYNTHESE.md#4-tests-de-charge-et-dimensionnement).

## Développement local (sans Docker)

```sh
uv python install 3.12
uv sync --locked
uv run --locked python -m pytest -q          # 46 tests, sans Docker ni réseau
uv run --locked ruff check . && uv run --locked ruff format --check .
uv run --locked python atelier.py download   # données locales
uv run --locked python atelier.py verifier   # empreintes et versions
uv run --locked jupyter lab exploration.ipynb
```

Les tests utilisent des données synthétiques, MLflow et les traces sur SQLite et un serveur
Prefect temporaire. Avec la pile démarrée, les scripts locaux visent ses services par défaut
(`MLFLOW_TRACKING_URI=http://localhost:5050`, PostgreSQL sur le port 5432) :

```sh
uv run --locked python main.py                                # les quatre étapes, sans Prefect
uv run --locked python predict.py --input heures.csv --output predictions.csv
```

## Intégration continue

Trois workflows indépendants, lancés en parallèle à chaque push sur `main` et pull request :

| Workflow | Fichier | Contenu |
|---|---|---|
| Lint | `.github/workflows/lint.yml` | `uv sync --locked`, `ruff check`, `ruff format --check` |
| Unit tests | `.github/workflows/unit-tests.yml` | `pytest` : 46 tests sans Docker ni réseau (données, contrôles, modèle, politique, API, flow Prefect) |
| E2E tests | `.github/workflows/e2e-tests.yml` | construction de l'image, `docker compose up --wait`, puis `scripts/e2e.sh` (nominal, lot invalide, MLflow indisponible, retour arrière, charge courte, traces et dashboard) ; journaux des services publiés en artefact |

Les actions tierces sont épinglées sur un SHA de commit et les workflows n'ont qu'un accès en
lecture au dépôt.

## Se repérer dans le code

| Fichier | Rôle |
|---|---|
| `main.py` | Enchaîner les quatre fonctions mères |
| `src/ingestion.py` | Recevoir les lots, valider, mettre en quarantaine, intégrer |
| `src/preprocessing.py` | Features, contrôle des valeurs, split temporel |
| `src/training.py` | Modèle et baseline |
| `src/evaluation.py` | Métriques, corpus gelé, preuves et publication MLflow |
| `src/acquisition.py`, `src/data_validation.py` | Téléchargement vérifié et rejeu ; contrat GX |
| `src/tracking.py`, `src/registry.py`, `src/qualification.py` | MLflow, registre et alias, politique |
| `src/flows.py` | Flows et déploiements Prefect |
| `src/db.py`, `src/alerts.py` | Traces PostgreSQL et alertes |
| `api/` | Service FastAPI et contrat d'entrée |
| `qualify.py`, `select_model.py`, `predict.py` | Qualifier, sélectionner ou revenir en arrière, prédire un CSV |
| `atelier.py` | Commandes : vérifier, télécharger, rejouer, incident, pipeline, servir |
| `configs/`, `policies/` | Configuration du pipeline ; politique de qualification |
| `tests/`, `scripts/e2e.sh`, `loadtest/` | Tests, recette de bout en bout, charge |
| `docker/` | Initialisation PostgreSQL, provisioning et dashboard Grafana |

## Problèmes courants

| Message | Action |
|---|---|
| `Cannot connect to the Docker daemon` | Démarrer Docker Desktop (ou `colima start`). |
| Port 5432, 3000, 4200, 5050, 8000 ou 8089 occupé | Définir `POSTGRES_PORT`, `GRAFANA_PORT`, `PREFECT_PORT`, `MLFLOW_PORT`, `API_PORT` ou `LOCUST_PORT` dans `.env`. |
| `/ready` répond 503 | Aucun champion encore : attendre le premier passage du pipeline (`docker compose logs -f pipeline`). |
| `MLflow injoignable` | `docker compose ps`, puis `docker compose up -d mlflow` ; le lot attend le passage suivant. |
| Lot en quarantaine | Lire le rapport dans `/data/rejected/` ; corriger la source, ne pas contourner la validation. |
| Archive UCI refusée (empreinte) | La source a changé : vérifier puis mettre à jour `data/manifest.json` en connaissance de cause. |

Pour arrêter : `docker compose stop`. Ne pas utiliser `docker compose down -v` pour un simple
arrêt : les volumes conservent runs, modèles, traces et données.
