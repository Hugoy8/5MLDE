# 7. Traces et supervision Grafana

Fichiers : `src/db.py`, `docker/grafana/`, `docker/postgres/init.sh`.

## Les six tables de traces

Créées automatiquement au premier accès (`metadata.create_all`), dans la base `bikeshare` de
PostgreSQL (SQLite pendant les tests).

| Table | Une ligne par… | Colonnes principales | Écrit par |
|---|---|---|---|
| `api_requests` | appel à l'API | route, méthode, statut, `latency_ms`, `model_version`, `n_items`, `error` | middleware de l'API |
| `predictions` | heure prédite | `request_id`, version, `features` (JSON), `predicted_cnt` | `/predict`, `/predict/batch` |
| `feedback` | retour terrain | `prediction_id` (unique, clé étrangère), `actual_cnt` | `/feedback` |
| `pipeline_runs` | passage du pipeline | statut, lots, `data_until`, version, MAE test / corpus / baseline, décision, promotion, erreur | flow `bike-pipeline` et son hook d'échec |
| `model_events` | sélection ou retour arrière | événement, de → vers, acteur, motif, détails | sélection automatique, `select_model.py` |
| `alerts` | alerte | source, sévérité, message, détails | `send_alert` |

Toutes les écritures passent par `db.record()` : **une indisponibilité de la base ne bloque
jamais le service** ; elle est journalisée (`Trace non enregistrée dans …`).

Volumes pendant la recette du 16/11 (fenêtre du dashboard) : 392 requêtes, 893 prédictions,
64 retours, 5 exécutions, 3 événements de modèle, 2 alertes.

## Pourquoi PostgreSQL + Grafana (et pas Prometheus)

- les traces sont des **événements métier** (une prédiction, sa version, son retour) qu'on veut
  **joindre** entre eux (MAE en ligne = jointure `feedback` ⨝ `predictions`) : c'est du SQL ;
- PostgreSQL est déjà là (Prefect l'utilise) : une source de données de moins à opérer ;
- Prometheus aurait ajouté un service et ne garde que des agrégats numériques.

## Le provisioning Grafana (tout est versionné)

| Fichier | Rôle |
|---|---|
| `docker/postgres/init.sh` | au premier démarrage de PostgreSQL : crée la base `prefect` et le rôle **`grafana_reader` en lecture seule** |
| `docker/grafana/provisioning/datasources/postgres.yaml` | source de données `bikeshare-postgres` connectée avec `grafana_reader` |
| `docker/grafana/provisioning/dashboards/provider.yaml` | charge les dashboards du dossier |
| `docker/grafana/dashboards/bikeshare.json` | le dashboard « Bike sharing — supervision MLOps » |

Grafana ne peut **rien écrire** dans la base. L'accès anonyme est en lecture (rôle Viewer) ;
l'administration reste protégée (`admin` / `GRAFANA_ADMIN_PASSWORD`). Rafraîchissement 10 s,
fenêtre par défaut : la dernière heure.

## Le dashboard, panneau par panneau

### Section « Service de prédiction »

| Panneau | Ce qu'il calcule | Comment le lire |
|---|---|---|
| Requêtes | nombre de lignes de `api_requests` sur la période | utilisation du service |
| Taux d'erreur | part des réponses ≥ 400, **4xx comprises** | 422 et 409 sont des erreurs client, pas des pannes |
| Erreurs 5xx | réponses ≥ 500 | **doit rester à 0** : c'est le vrai indicateur de panne |
| Latence p95 | 95e centile de la latence des `/predict*` en 200 | performance perçue |
| Version servie | dernière `model_version` vue dans `api_requests` | ce que l'API sert réellement |
| MAE en ligne | moyenne de `|prédit − observé|` sur les retours | qualité réelle du modèle en service |
| Débit par code HTTP | requêtes/s par minute et par statut | pics, rafales d'erreurs |
| Latence des prédictions | p50, p95, p99 par minute | dégradation sous charge |
| Prédictions par version | nombre de prédictions par minute et par version | voir une bascule de version |
| MAE en ligne par version | MAE des retours par tranche de 5 min et par version | comparer les versions sur le terrain |
| Dernières erreurs | les requêtes ≥ 400 avec leur message | diagnostic |

### Section « Pipeline d'entraînement »

| Panneau | Ce qu'il calcule | Comment le lire |
|---|---|---|
| Runs réussis / Runs en échec | lignes `SUCCEEDED` / `FAILED` de `pipeline_runs` | santé des traitements |
| Alertes | lignes de `alerts` | doit correspondre aux échecs |
| Champion | dernière `to_version` de `model_events` | version désignée par le registre |
| MAE champion | MAE corpus du dernier run qui a produit le champion | qualité attendue |
| Données jusqu'au | dernier `data_until` | fraîcheur du modèle |
| Exécutions du pipeline | tableau : fin, statut, durée, lots, données, lignes, version, MAE | historique complet |
| MAE sur le corpus par exécution | MAE modèle vs baseline à chaque passage réussi | évolution de la qualité |
| Sélections et retours arrière | `model_events` : date, événement, de, vers, acteur, motif | audit des mises en service |
| Alertes | tableau des alertes | motif de chaque échec |

**« Version servie » et « Champion » peuvent différer quelques secondes** : le registre change
d'abord, l'API suit l'alias en moins de 15 s. Les voir converger est une bonne démonstration.

## Ce que montrait la recette du 16/11

- 392 requêtes, taux d'erreur 6,6 % = **25 entrées invalides volontaires (422) + 1 retour en
  double (409)**, **0 erreur 5xx**, latence p95 52,4 ms ;
- version servie v1 (après retour arrière), MAE en ligne 50,3 ;
- pipeline : 3 runs réussis, 2 en échec (**exactement les deux incidents contrôlés**), 2 alertes,
  champion v1, MAE champion 59,7, données jusqu'au 2012-05-31 ;
- sélections : v1 (pipeline), v1 → v2 (pipeline), v2 → v1 (rollback, acteur « recette »).

## À essayer

```sh
open http://localhost:3000                     # dashboard par défaut
docker compose exec postgres psql -U bikeshare -c \
  "select status_code, count(*) from api_requests group by 1 order by 1;"
docker compose exec postgres psql -U bikeshare -c \
  "select event, from_version, to_version, actor, reason from model_events order by id;"
```
