# 5. Orchestration Prefect, gestion des échecs et alertes

Fichiers : `src/flows.py`, `src/alerts.py`, `atelier.py`.

## Pourquoi Prefect

| Besoin du sujet | Ce que Prefect apporte |
|---|---|
| enchaînement des étapes | les 4 fonctions mères deviennent des **tâches** d'un **flow** |
| déclenchement automatique | **déploiements planifiés** par intervalle |
| suivi des exécutions | interface (états, durées, journaux, graphe des tâches) |
| gestion des échecs | **reprises** conditionnelles, **hooks** d'échec |

Écartés : **cron** (déclenche mais ne suit rien, aucune reprise), **Airflow** (scheduler, base,
workers à opérer : trop lourd pour une exécution locale). Avec `prefect.serve()`, un seul
processus (le conteneur `pipeline`) exécute les flows : pas de pool de workers à gérer.

## Les deux flows

### `bike-replay` (toutes les 10 minutes)

Dépose le mois suivant dans `data/landing/` (voir [02](02-donnees.md)). Simule l'arrivée de
nouvelles données.

### `bike-pipeline` (toutes les 2 minutes)

```mermaid
flowchart LR
    I["ingestion<br/>load_data"] -->|UP_TO_DATE| STOP((fin))
    I --> P["pretraitement<br/>preprocess_data"] --> T["entrainement<br/>train_models"] --> E["evaluation<br/>evaluate_models"]
    E --> Q["qualification<br/>qualify_version"]
    Q -->|qualifiée| S["selection<br/>select_version"]
    Q -->|non qualifiée| F((alias inchangé))
```

À la fin d'un passage réussi :

- une ligne `SUCCEEDED` dans la table `pipeline_runs` (lots, données jusqu'au, version, MAE test,
  MAE corpus, MAE baseline, décision, promotion) ;
- un **artefact Markdown** `bike-pipeline-decision` dans Prefect : version, lots, MAE, décision,
  résultat de chaque contrôle de la politique.

## Les tâches et leurs reprises

| Tâche | Fonction | Reprises | Condition de reprise |
|---|---|---|---|
| `ingestion` | `load_data` | 2, toutes les 5 s | **seulement si `TrackingError`** (MLflow indisponible) |
| `pretraitement` | `preprocess_data` | aucune | — |
| `entrainement` | `train_models` | aucune | — |
| `evaluation` | `evaluate_models` | aucune | — |
| `qualification` | `qualify_version` | 2, toutes les 5 s | toute erreur |
| `selection` | `select_version` | 2, toutes les 5 s | seulement si `TrackingError` |

La fonction `_tracking_unavailable` regarde le type de l'exception : **une panne passagère du suivi
se rattrape ; un lot invalide (`ValidationError`) échoue immédiatement**, car il échouerait de la
même façon à chaque essai.

Toutes les tâches ont `cache_policy=NO_CACHE` : un résultat n'est jamais réutilisé d'un passage à
l'autre (les données changent).

## Concurrence et idempotence

- **`concurrency_limit=1`** sur le déploiement `bike-pipeline` : deux exécutions ne traitent
  jamais les mêmes lots en même temps (un passage long ne se fait pas doubler par le suivant).
- **Idempotence** : sans nouveau lot et si le snapshot a déjà un run `FINISHED`, l'ingestion
  renvoie `UP_TO_DATE` et le flow s'arrête. Un passage toutes les 2 minutes ne crée donc ni run
  ni version inutile.

## Gestion des échecs : le hook `_on_failure`

Branché sur `on_failure` **et** `on_crashed` du flow `bike-pipeline` : quelle que soit l'étape
fautive, le hook :

1. envoie une **alerte** (`send_alert`) ;
2. écrit une ligne `FAILED` dans `pipeline_runs` avec le message d'erreur.

## Les alertes (`src/alerts.py`)

Une alerte part sur trois canaux :

| Canal | Où la voir |
|---|---|
| journal applicatif (niveau ERROR) | `docker compose logs pipeline` |
| table `alerts` de PostgreSQL | Grafana : stat « Alertes » et tableau « Alertes » |
| webhook optionnel `ALERT_WEBHOOK_URL` (Slack ou Discord) | le canal configuré |

Le webhook envoie `{"text": …, "content": …}` : `text` pour Slack, `content` pour Discord. S'il
est injoignable, un avertissement est journalisé et le pipeline continue.

> Point à connaître : le webhook n'est couvert ni par les tests unitaires ni par la recette e2e.
> Pour le montrer en démo, renseigner `ALERT_WEBHOOK_URL` dans `.env` (webhook Discord) puis
> `docker compose up -d pipeline`.

## Que se passe-t-il quand…

| Situation | Comportement | Visible où |
|---|---|---|
| un lot est invalide | quarantaine, run MLflow `FAILED`, `ValidationError`, alerte, aucun entraînement ; l'API continue | Prefect (Failed), Grafana (Runs en échec, Alertes), `data/rejected/` |
| MLflow est arrêté au début d'un passage | `TrackingError`, 2 reprises (≈ 16 s), échec explicite, alerte ; le lot reste dans `landing/` | Prefect (Retry 1/2, 2/2), Grafana |
| MLflow tombe en plein entraînement | run clos en `FAILED` si possible, alerte ; le snapshot déjà intégré sera réentraîné au passage suivant | Prefect, Grafana |
| MLflow revient | le passage suivant traite le lot en attente, sans intervention | Prefect (Completed) |
| le worker est tué en plein run (plantage, OOM, `docker compose kill`) | le run reste `Running` jusqu'au redémarrage du worker, qui le passe en `Crashed` (`recover_orphan_runs`), écrit l'alerte et la trace `FAILED` et clôt le run MLflow en `KILLED` ; sans cela il garderait l'unique place de concurrence et bloquerait tous les passages | Prefect (Crashed), Grafana (Runs en échec, Alertes), MLflow |
| PostgreSQL est indisponible | l'API continue de prédire mais ses traces sont perdues (avertissement journalisé) et `/feedback` répond 503 ; le serveur Prefect, dont la base est aussi dans PostgreSQL, ne peut plus orchestrer : aucun passage du pipeline jusqu'au retour de la base. Aucune alerte (cas non joué par la recette) | journaux |
| la version n'est pas qualifiée | passage `SUCCEEDED`, décision `rejected` ou `pending`, alias inchangé | Prefect (artefact), Grafana (Exécutions) |
| la version est qualifiée mais moins bonne | passage `SUCCEEDED`, sélection refusée, alias inchangé | artefact Prefect |

## Démarrage du worker (`atelier.py serve`)

C'est la commande du conteneur `pipeline`. `serve_deployments` :

1. télécharge et vérifie les données ;
2. si aucun mois n'a jamais été livré, livre les **14 mois** d'historique initial ;
3. sert les deux déploiements, planifiés toutes les 2 min et 10 min ;
   avec `BIKESHARE_SCHEDULES=off`, ils sont servis **sans planification** (déclenchement manuel :
   démo pas à pas, CI).

## Les commandes `atelier.py`

| Commande | Effet |
|---|---|
| `verifier` | contrôle les empreintes des données et affiche les versions des bibliothèques |
| `download` | télécharge et vérifie l'archive UCI, construit le corpus |
| `replay [--count N]` | livre le(s) mois suivant(s) dans `landing/` |
| `inject-bad-batch` | fabrique un lot corrompu (incident contrôlé) |
| `trigger` | lance `bike-pipeline` **via le déploiement Prefect** et attend la fin ; code de sortie 1 si échec |
| `pipeline` | exécute le flow **dans le processus courant** (contourne la limite de concurrence) |
| `serve` | télécharge, livre l'historique initial, sert les déploiements |

Avec la pile démarrée, préférer `trigger` à `pipeline` : `trigger` respecte la limite de
concurrence et laisse une trace dans le serveur Prefect.

## À essayer

```sh
open http://localhost:4200                                   # Deployments, Runs
docker compose exec pipeline python atelier.py trigger       # un passage complet
docker compose stop mlflow
docker compose exec pipeline python atelier.py replay
docker compose exec pipeline python atelier.py trigger       # échoue après 2 reprises
docker compose up -d mlflow
docker compose exec pipeline python atelier.py trigger       # traite le lot en attente
```
