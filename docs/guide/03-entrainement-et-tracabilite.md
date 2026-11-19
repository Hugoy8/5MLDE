# 3. Entraînement, évaluation et traçabilité MLflow

Fichiers : `main.py`, `src/preprocessing.py`, `src/training.py`, `src/evaluation.py`, `src/tracking.py`.

## Les quatre fonctions mères

Le projet reprend l'organisation de la correction des TP1 à TP3. `main.py` ne contient **aucune
logique métier**, seulement l'enchaînement :

```python
data = load_data(config_path)  # src/ingestion.py
if data.up_to_date:  # aucun lot, snapshot déjà entraîné
    return None
prepared_data = preprocess_data(data)  # src/preprocessing.py
trained_models = train_models(prepared_data)  # src/training.py
return evaluate_models(trained_models)  # src/evaluation.py
```

Chaque fonction reçoit l'objet produit par la précédente et en renvoie un nouveau :

| Étape | Reçoit | Renvoie (dataclass) | Contient |
|---|---|---|---|
| `load_data` | chemin de config | `IngestedData` | snapshot validé, config, provenance, **tracker** |
| `preprocess_data` | `IngestedData` | `PreparedData` | `X_train`, `X_test`, `y_train`, `y_test`, résumé du split |
| `train_models` | `PreparedData` | `TrainedModels` | modèle, baseline, paramètres, durée, données de test |
| `evaluate_models` | `TrainedModels` | `EvaluationReport` | `run_id`, nom et numéro de version, métriques, preuves |

Le **tracker** (objet `Tracker` de `src/tracking.py`) circule d'étape en étape : c'est le run MLflow
ouvert par l'ingestion. Chaque étape y écrit ce qui la concerne, et **toute exception clôt le run
en `FAILED`** avec le nom de l'étape fautive (`tracker.fail("training: …")`). Aucun run ne reste
bloqué en `RUNNING`.

Prefect décore ces mêmes fonctions en tâches (voir [05](05-orchestration-et-alertes.md)) : les
frontières métier sont identiques avec ou sans orchestrateur.

## Prétraitement (`preprocess_data`)

1. **Contrôle des types** (`coerce_values`) : une valeur non numérique dans une feature ou dans
   `cnt` lève `PreprocessingError`. Elle ne devient jamais un `NaN` silencieux.
2. **Retrait du corpus réservé** : par sécurité, toute heure présente dans le corpus de
   qualification est retirée (elle n'est normalement jamais rejouée).
3. **Split temporel** (`temporal_split`) : le **dernier mois** du snapshot sert de test interne,
   tout le reste sert à apprendre. Le modèle ne voit jamais le futur.
4. **Features** : 12 colonnes, identiques à l'entraînement et à l'inférence :
   `season, yr, mnth, hr, holiday, weekday, workingday, weathersit, temp, atemp, hum, windspeed`.

Pourquoi un split temporel ? Les locations augmentent de 65 % entre 2011 et 2012 et suivent les
saisons. Un tirage aléatoire mettrait des heures de juillet 2012 dans le train et dans le test :
le modèle « connaîtrait » déjà la période testée et la performance serait surestimée.

Dans MLflow : paramètres `preprocess.*` (périodes, tailles), artefact
`preprocessing/partitions.json` avec **l'empreinte de la liste des heures** de chaque partition
(on peut prouver quel split a été utilisé), et le jeu `train` enregistré comme dataset.

## Entraînement (`train_models`)

### Le modèle

`HistGradientBoostingRegressor` (scikit-learn), paramètres dans `configs/pipeline.yaml` :

| Paramètre | Valeur | Pourquoi |
|---|---|---|
| `loss` | `poisson` | `cnt` est un **comptage** positif ; prédictions toujours ≥ 0 |
| `learning_rate` | 0.08 | apprentissage progressif |
| `max_iter` | 300 | nombre d'arbres |
| `max_leaf_nodes` | 31 | complexité de chaque arbre |
| `min_samples_leaf` | 20 | évite d'apprendre des cas isolés |
| `seed` | 42 | reproductibilité |

Pourquoi des arbres boostés ? Les effets sont **non linéaires** (pics à 8 h et 17-18 h les jours
ouvrés, courbe en cloche le week-end, chute sous la pluie) et **interagissent** avec l'heure. Les
arbres le capturent sans préparation. Entraînement ≈ 1,5 s.

### La baseline « profil horaire »

`HourlyProfileBaseline` prédit la **moyenne observée pour chaque couple (heure, jour ouvré ou
non)** sur le train ; pour un couple jamais vu, la moyenne globale. C'est la référence à battre :
naïve, mais exigeante, car elle capture déjà le rythme domicile-travail.

## Évaluation (`evaluate_models`)

Les mêmes métriques sont calculées pour le modèle **et** la baseline, sur deux jeux :

| Jeu | Préfixe dans MLflow | Contenu | Sert à |
|---|---|---|---|
| test interne | `test.*` | le dernier mois du snapshot | contrôler l'entraînement |
| corpus de qualification | `validation.*` | nov.-déc. 2012, gelé, **toujours le même** | comparer **toutes** les versions, décider |

Attention au vocabulaire : dans MLflow, **`validation.*` désigne le corpus de qualification**.

Métriques : `mae`, `rmse`, `r2`, `baseline_mae`, `baseline_rmse`, `baseline_r2`, `n`, et le détail
**par météo** (`mae_par_meteo`, `baseline_mae_par_meteo`) utilisé par la politique.

Le corpus est **re-haché à chaque lecture** et comparé au manifeste : un corpus modifié arrête
l'évaluation.

### Publication

1. le modèle est journalisé et **enregistré dans le registre** (`bike-demand`, nouvelle version) ;
2. la version reçoit immédiatement le tag `qualification=pending` ;
3. le fichier `evidence/evidence.json` regroupe les **preuves** nécessaires pour juger la version
   sans la réentraîner : provenance, empreinte du corpus, métriques test et qualification,
   baseline, paramètres, et **200 prédictions de référence** (pour le contrôle de rechargement) ;
4. le run passe en `FINISHED`.

**Sérialisation skops** au lieu de pickle : charger un pickle peut exécuter du code arbitraire.
Avec skops, seuls les types déclarés de confiance sont chargés (ici un seul : le prédicteur
interne des arbres de scikit-learn).

## Ce que contient un run MLflow

| Catégorie | Exemples | Écrit par |
|---|---|---|
| Tags de run | `data.snapshot_sha256`, `data.until`, `code.git_revision`, `code.dirty_worktree`, `python`, `batches`, `etape`, `qualification`, `reload` | ingestion, chaque étape, qualification |
| Paramètres | `data.*` (empreinte, lignes, mois, lots), `preprocess.*`, `model.*`, `baseline.type` | ingestion, prétraitement, entraînement |
| Métriques | `train_seconds`, `train_rows`, `test.*`, `validation.*` | entraînement, évaluation |
| Datasets | `train` (contexte training), `qualification` (contexte validation) | prétraitement, évaluation |
| Artefacts `donnees/` | le snapshot exact utilisé | ingestion |
| Artefacts `validation/` | rapports Great Expectations des lots et du snapshot | ingestion |
| Artefacts `config/` | configuration résolue, `pipeline.yaml`, politique | ingestion, évaluation |
| Artefacts `preprocessing/` | `partitions.json` (empreintes du split) | prétraitement |
| Artefacts `code/` | `src/*.py`, `main.py`, `pyproject.toml`, `uv.lock` | évaluation |
| Artefacts `evaluation/`, `evidence/` | rapport de métriques, preuves, contrôle de rechargement | évaluation, qualification |
| Artefacts `reports/` | un rapport par qualification, jamais écrasé | qualification |
| Modèle | `model/` (skops, exemple d'entrée, dépendances épinglées) | évaluation |

**Retrouver l'origine d'un modèle sans ouvrir le code** : MLflow → Models → `bike-demand` →
version N → lien vers le run → onglets Overview (tags, métriques) et Artifacts (données, code,
config, preuves).

## Le module technique `tracking.py`

- **`Tracker`** : toutes les écritures (paramètres, métriques, tags, artefacts, datasets, modèle).
  Chaque erreur MLflow devient une **`TrackingError`** explicite.
- **`ensure_available()`** : interroge `/health` de MLflow (3 essais) ; si le serveur ne répond
  pas : « MLflow injoignable sur … : aucun run créé, aucun modèle publié ».
- **`already_trained()`** : cherche un run `FINISHED` portant l'empreinte du snapshot (idempotence).
- **`log_model()`** : si une version existe déjà pour ce run (reprise après panne), elle est
  réutilisée : pas de version dupliquée.

## À essayer

```sh
uv run --locked python main.py              # les 4 étapes, sans Prefect (pile démarrée)
open http://localhost:5050                  # Experiments → bike-demand → un run
```

## Questions fréquentes

- **Pourquoi le test interne et le corpus donnent-ils des MAE différentes ?** Ce ne sont pas les
  mêmes mois. Le corpus (fin 2012, demande en baisse) est le juge commun à toutes les versions.
- **Le champion n'apprend pas son dernier mois ?** Exact : il sert de test interne. Réentraîner
  sur tout l'historique avant sélection est une évolution simple, listée dans les limites.
