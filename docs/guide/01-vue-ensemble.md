# 1. Vue d'ensemble

## Le sujet en une phrase

Prévoir le **nombre de locations de vélos sur une heure** (`cnt`) à Washington D.C. à partir du
calendrier et de la météo, et surtout **industrialiser** ce modèle : données contrôlées,
entraînement orchestré, versions tracées et sélectionnées par des règles, API, retours terrain,
tests de charge et supervision.

Le sujet 5MLDE l'annonce clairement : **la performance du modèle n'est pas évaluée**. Le modèle
est volontairement simple (`HistGradientBoostingRegressor`). Les métriques servent à **prendre des
décisions** (publier, promouvoir, revenir en arrière), pas à gagner un concours.

**Usage métier imaginé** : un opérateur de vélos en libre-service veut anticiper la demande heure
par heure pour rééquilibrer ses stations (déplacer des vélos avant le pic de 8 h) et planifier
la maintenance aux heures creuses.

## Les sept services

`docker compose up` lance sept conteneurs. Chacun a un rôle unique.

| Service | Image | Port local | Rôle | Données persistées (volume) |
|---|---|---|---|---|
| `postgres` | postgres 17 | 5432 | traces de l'API et du pipeline ; base interne de Prefect | `postgres_data` |
| `mlflow` | mlflow 3.18 | 5050 | runs, métriques, artefacts, registre des modèles, alias | `mlflow_data` |
| `prefect` | prefect 3.9 | 4200 | serveur d'orchestration : planification, suivi, journaux | (dans PostgreSQL) |
| `pipeline` | image du projet | — | worker Prefect : télécharge les données puis exécute les flows | `bikeshare_data` (`/data`) |
| `api` | image du projet | 8000 | FastAPI : sert le modèle `champion`, trace chaque appel | — |
| `grafana` | grafana 13 | 3000 | dashboard de supervision (lecture seule sur PostgreSQL) | `grafana_data` |
| `locust` | locust 2.47 | 8089 | générateur de charge contre l'API | — |

`pipeline` et `api` utilisent **la même image** (`Dockerfile`) : mêmes dépendances, même code.

## Architecture

```mermaid
flowchart TB
    UCI[("UCI Bike Sharing<br/>archive vérifiée SHA-256")] --> Landing["data/landing<br/>lots mensuels"]
    Landing --> Prefect
    subgraph Prefect["Prefect : bike-replay (10 min) et bike-pipeline (2 min)"]
        I["Ingestion<br/>+ contrôles GX"] -->|conforme| P[Prétraitement]
        P --> T[Entraînement] --> E[Évaluation]
        E --> Q[Qualification] --> S[Sélection]
        I -->|non conforme| R["Quarantaine + alerte"]
    end
    Prefect -->|runs, métriques, modèles| MLflow[("MLflow<br/>registre, alias champion")]
    MLflow -->|suit l'alias toutes les 15 s| API["FastAPI"]
    Locust --> API
    API -->|requêtes, prédictions, durées, erreurs, feedbacks| PG[("PostgreSQL")]
    Prefect -->|exécutions, sélections, alertes| PG
    PG --> Grafana
```

## La vie d'un lot de données, de bout en bout

C'est le fil rouge du projet. Suivre un mois de données du téléchargement à la supervision :

```mermaid
sequenceDiagram
    participant R as bike-replay (Prefect)
    participant L as data/landing
    participant P as bike-pipeline (Prefect)
    participant M as MLflow
    participant A as API
    participant DB as PostgreSQL
    participant G as Grafana
    R->>L: dépose hour-2012-03.csv (copie exacte des lignes d'origine)
    P->>M: MLflow est-il joignable ? (sinon échec + reprises)
    P->>M: ouvre un run « entrainement-… »
    P->>P: valide le lot (Great Expectations + règles métier)
    alt lot non conforme
        P->>L: déplace le lot dans rejected/ avec son rapport
        P->>M: run FAILED
        P->>DB: alerte + exécution FAILED
    else lot conforme
        P->>P: intègre le lot au snapshot, split temporel, entraîne, évalue
        P->>M: publie modèle + preuves → nouvelle version (qualification=pending)
        P->>M: qualifie (rechargement + politique) → production-ready ou rejected
        P->>M: sélectionne si meilleure que le champion → alias champion
        P->>DB: exécution SUCCEEDED, événement de sélection
        A->>M: (≤ 15 s) l'alias a changé → charge la nouvelle version
    end
    A->>DB: chaque prédiction, sa version, sa durée, ses erreurs
    G->>DB: lit les traces en lecture seule
```

En pratique, au premier démarrage :

1. le worker télécharge l'archive UCI et vérifie trois empreintes SHA-256 ;
2. il livre **14 mois** d'historique (janvier 2011 → février 2012) dans `data/landing/` ;
3. `bike-pipeline` (toutes les 2 min) les valide, les intègre et entraîne **v1** ; v1 est
   qualifiée, aucun champion n'existe, elle devient `champion` ; l'API la charge :
   **le premier modèle est servi environ 2 min 20 après le lancement** ;
4. `bike-replay` (toutes les 10 min) livre ensuite un mois de plus, jusqu'à octobre 2012 ;
5. chaque nouveau mois produit une nouvelle version, promue seulement si elle améliore le champion.

## Les décisions automatiques en un coup d'œil

| Situation | Décision | Où c'est codé |
|---|---|---|
| Lot non conforme | quarantaine, run `FAILED`, alerte, **aucun entraînement** | `src/ingestion.py` |
| MLflow injoignable | échec explicite, 2 reprises, alerte ; le lot attend | `src/tracking.py`, `src/flows.py` |
| Aucun nouveau lot, snapshot déjà entraîné | rien n'est refait (`UP_TO_DATE`) | `src/ingestion.py` |
| Version qui ne respecte pas la politique | `rejected` ou `pending`, jamais servie | `src/qualification.py` |
| Version qualifiée mais pas assez meilleure (< 1 %) | non sélectionnée, champion inchangé | `src/registry.py` |
| Régression constatée | retour arrière en une commande | `select_model.py --rollback` |
| MLflow tombe pendant que l'API tourne | l'API continue de servir la version chargée | `api/main.py` |
| PostgreSQL tombe | l'API répond quand même ; la trace est perdue et journalisée | `src/db.py` |

## Correspondance avec le sujet

| Attendu du sujet | Où le trouver | Guide |
|---|---|---|
| Code et reproductibilité | `src/`, `configs/`, `uv.lock`, `Dockerfile`, `tests/`, README | [09](09-infrastructure-et-configuration.md), [10](10-tests-et-ci.md) |
| Données : ingestion, contrôles, interruption | `acquisition.py`, `data_validation.py`, `ingestion.py` | [02](02-donnees.md) |
| Orchestration, échecs, alertes | `flows.py`, `alerts.py`, `atelier.py` | [05](05-orchestration-et-alertes.md) |
| Traçabilité, versions, tags, règles, retour arrière | `tracking.py`, `evaluation.py`, `qualification.py`, `registry.py` | [03](03-entrainement-et-tracabilite.md), [04](04-qualification-et-mise-en-service.md) |
| API : en ligne, par lot, validation, erreurs, version | `api/` | [06](06-api-et-retours.md) |
| Retours et persistance | `/feedback`, `db.py` | [06](06-api-et-retours.md), [07](07-supervision.md) |
| Charge et déploiement | `loadtest/`, `docs/loadtest/results.csv` | [08](08-charge-et-dimensionnement.md) |
| Supervision | `docker/grafana/` | [07](07-supervision.md) |
| Démonstration nominale et incidents | `scripts/e2e.sh`, `atelier.py` | [10](10-tests-et-ci.md), [11](11-soutenance.md) |

## Glossaire

| Terme | Sens dans le projet |
|---|---|
| **Lot** | un fichier mensuel `hour-AAAA-MM.csv` déposé dans `data/landing/` |
| **Rejeu** | simulation de l'arrivée des données : le jeu historique est livré mois par mois |
| **Snapshot** (`data/curated/hour.csv`) | toutes les heures validées et intégrées jusqu'ici ; c'est ce qui est appris |
| **Quarantaine** (`data/rejected/`) | lots refusés et leur rapport de validation |
| **Corpus de qualification** | novembre-décembre 2012 (1 460 h), gelé, jamais appris, empreinté : sert à comparer toutes les versions |
| **Test interne** | le dernier mois du snapshot, retiré de l'apprentissage (split temporel) |
| **Baseline** | prédiction naïve : moyenne des locations par heure et type de jour (ouvré ou non) |
| **Run MLflow** | un entraînement complet, avec ses données, paramètres, métriques, artefacts |
| **Version** | un modèle enregistré dans le registre MLflow (`bike-demand` v1, v2…) |
| **Preuves** (`evidence.json`) | tout ce qu'il faut pour juger une version sans la réentraîner |
| **Politique** | règles de qualification versionnées (`policies/qualification-v1.json`) |
| **Statuts** | `pending` (preuve manquante), `production-ready`, `rejected`, `demo-only` (données synthétiques) |
| **Alias `champion`** | la version servie par l'API |
| **Alias `previous-champion`** | l'ancien champion, cible du retour arrière |
| **Flow / déploiement / tâche** | vocabulaire Prefect : programme orchestré / version planifiable / étape suivie |
| **MAE** | erreur absolue moyenne, en locations par heure (métrique principale) |
| **RMSE, R²** | erreur quadratique (pénalise les grosses erreurs) ; part de variance expliquée |
| **p50, p95, p99** | latence sous laquelle passent 50 %, 95 %, 99 % des requêtes |
| **Worker Uvicorn** | processus de l'API ; plusieurs workers traitent des requêtes en parallèle |

## À essayer

```sh
docker compose ps                         # les 7 services et leur état de santé
docker compose logs -f pipeline           # suivre les passages du pipeline
curl -s localhost:8000/model              # version servie par l'API
```
