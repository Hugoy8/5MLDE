# 10. Tests, recette de bout en bout et intégration continue

Fichiers : `tests/`, `scripts/e2e.sh`, `.github/workflows/`.

Trois niveaux, du plus rapide au plus complet :

| Niveau | Durée | Besoin | Ce qui est prouvé |
|---|---|---|---|
| Tests unitaires et d'intégration (`pytest`) | ≈ 40 s | rien (ni Docker ni réseau) | chaque règle et chaque chemin d'erreur |
| Recette de bout en bout (`scripts/e2e.sh`) | ≈ 2 min 45 | pile Docker neuve | la chaîne réelle : nominal, 2 incidents, retour arrière, charge, supervision |
| CI GitHub Actions | à chaque push / PR | — | lint + tests + recette, automatiquement |

## Les tests `pytest` (46)

### Comment ils tournent sans infrastructure

- **Données synthétiques** (`tests/conftest.py`, `make_hours`) : des heures au format UCI exact,
  avec des pics domicile-travail et un effet de la température, générées pour les mois voulus.
- **Configuration isolée** (`config_file`) : chaque test a son propre dossier de données
  temporaire, un modèle plus petit (`max_iter=50`) et une politique permissive (le modèle
  synthétique doit pouvoir être qualifié).
- **MLflow et traces sur SQLite** (`MLFLOW_TRACKING_URI=sqlite:///…`, `DATABASE_URL=sqlite:///…`).
- **Serveur Prefect temporaire** (`prefect_test_harness`).

### Ce que prouve chaque fichier

| Fichier | Tests | Ce qui est démontré |
|---|---:|---|
| `test_data.py` | 4 | rejeu dans l'ordre sans les mois réservés ; lot = copie exacte des lignes d'origine ; lot corrompu refusé sans consommer le mois ; archive à mauvaise empreinte refusée |
| `test_validation.py` | 10 | lot conforme accepté ; colonne absente ; valeurs hors plage (`hum` 1,4, `hr` 24, `weathersit` 5, `cnt` −1) ; somme `cnt` ; calendrier incohérent ; heure en double ou déjà intégrée ; lot plus grand qu'un mois |
| `test_pipeline.py` | 5 | features sans la cible ni ses composantes ; colonne manquante refusée ; valeur non numérique refusée ; split temporel sans futur dans le train ; baseline (profil horaire, repli sur la moyenne) |
| `test_qualification.py` | 10 | cas conforme `production-ready` ; refus pour seuil, gain insuffisant, segment fréquent dégradé ; segment rare ignoré ; `pending` pour métrique absente ou infinie et pour corpus incompatible ; rechargement faux ou absent → `rejected` ; données synthétiques → `demo-only` |
| `test_api.py` | 11 | 200 avec version et trace ; 5 entrées invalides refusées en 422 et tracées (hors plage, texte au lieu d'entier, `workingday` incohérent, champ inconnu, champ manquant) ; lot ; feedback 201 / 404 / 409 ; 503 sans champion ; 500 tracé ; ancienne version servie si le rafraîchissement échoue |
| `test_flow.py` | 6 | flow Prefect complet : publication, qualification, sélection, `UP_TO_DATE`, retour arrière ; lot invalide → quarantaine, run `FAILED`, alerte, aucun modèle ; tag manuel ou version moins bonne refusés comme champion ; MLflow indisponible → échec et alerte ; worker tué en plein run → run orphelin clos au redémarrage ; `main.py` et `predict.py` |

```sh
uv run --locked python -m pytest -q                      # tout
uv run --locked python -m pytest -q tests/test_api.py    # un fichier
uv run --locked python -m pytest -q -k rollback          # par nom
```

## La recette de bout en bout (`scripts/e2e.sh`)

Prérequis : une pile **neuve et sans planification**, pour un déroulé déterministe :

```sh
docker compose down -v
BIKESHARE_SCHEDULES=off docker compose up -d --build --wait
./scripts/e2e.sh
```

| Étape | Actions | Vérifié (sinon échec) |
|---|---|---|
| 1. Démarrage | attendre le déploiement `bike-pipeline` | ≥ 14 lots dans `landing/` |
| 2. Premier entraînement | `atelier.py trigger` | tous les workers de l'API répondent `/ready` |
| 3. API | `/predict`, `/predict/batch`, `/feedback` ×2, entrée invalide | version dans la réponse ; 200, 201, **409**, **422** |
| 4. Lot invalide | `inject-bad-batch` puis `trigger` | le trigger **échoue** ; alerte « quarantaine » ; rapport dans `rejected/` |
| 5. Deux nouveaux mois | `replay --count 2` puis `trigger` | nouvelle version **promue** ; l'API la sert |
| 6. MLflow indisponible | `stop mlflow`, `replay`, `trigger` | le trigger **échoue** ; alerte « MLflow injoignable » ; **l'API sert toujours** (200) ; après redémarrage, nouveau `trigger` |
| 7. Retour arrière | `select_model.py --rollback` | l'API revient à la version précédente |
| 8. Charge courte | Locust, 20 utilisateurs, 15 s | aucun échec toléré |
| 9. Traces et supervision | comptages SQL | les 6 tables non vides ; 422 tracés avec leur erreur ; source Grafana saine ; dashboard présent |

Particularité : comme **chaque worker de l'API suit l'alias de son côté**, le script interroge
plusieurs fois `/model` (`all_workers`) avant de conclure qu'une bascule de version est faite.

Résultat documenté : **réussie en 2 min 44 s** (voir [SYNTHESE.md](../SYNTHESE.md)).

## L'intégration continue (`.github/workflows/`)

Trois workflows indépendants, lancés **en parallèle** à chaque push sur `main` et à chaque pull
request (et à la main) :

| Workflow | Fichier | Contenu |
|---|---|---|
| Lint | `lint.yml` | `uv sync --locked`, `ruff check`, `ruff format --check` |
| Unit tests | `unit-tests.yml` | `pytest` (46 tests) |
| E2E tests | `e2e-tests.yml` | build de l'image, `docker compose up --wait`, `scripts/e2e.sh`, journaux des services publiés en artefact, `down -v` |

Bonnes pratiques appliquées :

- actions tierces **épinglées sur un SHA de commit** (pas sur une étiquette modifiable) ;
- `permissions: contents: read` : les workflows ne peuvent rien écrire dans le dépôt ;
- `concurrency` : un nouveau push annule l'exécution précédente de la même branche ;
- `GIT_COMMIT` passé au build : la révision exacte est tracée dans MLflow.

## À essayer

```sh
uv run --locked ruff check . && uv run --locked ruff format --check .
uv run --locked python -m pytest -q
gh run list --limit 5          # dernières exécutions de la CI
```
