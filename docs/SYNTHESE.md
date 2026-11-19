# Synthèse des choix et résultats OPS

**Auteurs** : Hugo PONTHIEUX et Adrien CZESNALOWICZ (binôme, SUPINFO).

Projet : prévision des locations horaires de vélos (UCI Bike Sharing). Ce document résume les
décisions techniques, les preuves d'intégration, les tests de charge avec le dimensionnement
recommandé, et les limites connues. Mesures relevées le 16 novembre 2026 sur un Mac Apple
Silicon, Docker Desktop (VM de 8 vCPU et 6 Go), Python 3.12.

## 1. Décisions techniques

| Besoin | Choix | Justification | Écarté |
|---|---|---|---|
| Socle | structure de la correction TP1-TP3 : `main.py` et quatre fonctions mères, `Tracker`, `decide()`, sélection distincte | frontières métier connues et testées ; Prefect et l'API s'ajoutent autour sans les modifier | réécrire une architecture propre au projet |
| Reproductibilité | uv, `uv.lock`, Python 3.12, une seule image Docker | mêmes versions en local, en CI et dans les conteneurs | `requirements.txt` non verrouillé |
| Données | téléchargement officiel + 3 empreintes SHA-256 (`data/manifest.json`) | aucune donnée dans le dépôt ; toute dérive de la source est bloquante | versionner les CSV |
| Arrivée de données | rejeu mois par mois, copie octet pour octet | flux réaliste sur un jeu historique, lots auditables | découpage aléatoire |
| Évaluation | split temporel + corpus gelé (nov.-déc. 2012), retiré de l'apprentissage | pas de fuite du futur ; toutes les versions comparées sur les mêmes heures | split aléatoire |
| Baseline | moyenne par heure et type de jour | référence naïve mais exigeante (profil des trajets) | moyenne globale, trop facile à battre |
| Modèle | `HistGradientBoostingRegressor`, perte de Poisson | non-linéarités sans préparation ; comptages positifs ; entraînement ≈ 1,5 s | réseau de neurones, hors sujet |
| Contrôles qualité | Great Expectations + 5 règles métier, run ouvert avant la barrière | contrat déclaratif vu en cours ; un lot refusé laisse un run `FAILED` motivé | contrôles dispersés |
| Orchestration | Prefect 3 : les 4 fonctions décorées en tâches, `serve`, 2 déploiements planifiés | planification, reprises ciblées, hooks d'échec, UI, sans pool de workers | cron (aucun suivi), Airflow (plus lourd) |
| Reprises | uniquement sur `TrackingError` (MLflow indisponible) | une panne passagère se rattrape ; un lot invalide ne doit jamais être réessayé | reprise sur toute erreur |
| Concurrence | `concurrency_limit=1` sur `bike-pipeline` | deux exécutions ne traitent jamais les mêmes lots | verrou fichier maison |
| Reprise après plantage | au démarrage, le worker passe en `Crashed` les runs restés actifs, alerte et clôt leur run MLflow (`KILLED`) | un worker tué en plein run ne garde pas la place de concurrence : les passages suivants repartent | intervention manuelle dans l'interface |
| Idempotence | aucun lot reçu et run `FINISHED` pour l'empreinte du snapshot → rien à faire | un passage planifié toutes les 2 min ne recrée pas de run ni de version | réentraîner à chaque passage |
| Traçabilité | MLflow 3 : run explicite, datasets, code, `uv.lock`, configuration, partitions, preuves | répond au contrat du TP3 (données, code, paramètres, évaluation, livraison) | métrique finale et fichier du modèle seuls |
| Sérialisation | skops avec un seul type déclaré de confiance | pas d'exécution de pickle arbitraire au chargement | cloudpickle |
| Qualification | politique JSON versionnée (`policies/qualification-v1.json`), fonction pure, tags et rapport par évaluation | testable sans MLflow ; une preuve manquante vaut `pending`, pas acceptation | seuil codé en dur |
| Sélection | alias `champion` / `previous-champion`, décision recalculée depuis les preuves | un tag saisi à la main ne suffit pas ; retour arrière en une commande | stages Production/Staging (dépréciés) |
| Rechargement API | chaque worker suit l'alias toutes les 15 s | cohérent avec plusieurs workers ; continue de servir si MLflow tombe | endpoint de rechargement (un seul worker touché) |
| Traces | PostgreSQL via SQLAlchemy Core | SQL direct pour Grafana, base partagée avec Prefect, SQLite en test | fichiers de logs |
| Supervision | Grafana provisionné, rôle SQL en lecture seule | dashboard versionné, aucune écriture possible depuis Grafana | Prometheus (une source de plus) |
| Alertes | hook Prefect → table `alerts`, journal, webhook optionnel | même chemin pour toute étape en échec, visible dans Grafana | alerte Grafana seule |
| Sécurité | ports sur 127.0.0.1, utilisateur non root, aucun secret versionné | adapté à une exécution locale | — |

## 2. Preuves d'intégration

### Lancement depuis zéro

`docker compose down -v` puis `docker compose up -d --build` : pile saine en **22 s** (images en
cache), archive UCI téléchargée et vérifiée, 14 mois livrés, premier passage planifié du pipeline
et **premier champion servi par l'API 2 min 21 s après le lancement**.

### Tests automatisés

`uv run --locked python -m pytest -q` : **46 tests réussis en ≈ 40 s**, sans Docker ni réseau
(données synthétiques, MLflow et traces sur SQLite, serveur Prefect temporaire).

| Fichier | Ce qui est démontré |
|---|---|
| `test_data.py` | rejeu ordonné, mois réservés jamais livrés, copie exacte, lot corrompu refusé, archive à mauvaise empreinte rejetée |
| `test_validation.py` | colonne absente, valeurs hors plage, somme `cnt`, calendrier incohérent, doublons, heure déjà intégrée, taille de lot |
| `test_pipeline.py` | features sans fuite, valeur non numérique refusée, split temporel sans recouvrement, baseline |
| `test_qualification.py` | cas accepté ; refus pour seuil, gain, segment météo dégradé, rechargement ; `pending` pour métrique infinie ou corpus incompatible ; `demo-only` |
| `test_api.py` | 200 tracé avec version, 422 tracé, lot, feedback 201/404/409, 503 sans modèle, 500 tracé, ancienne version servie si MLflow tombe |
| `test_flow.py` | flow Prefect complet : publication, qualification, sélection, `UP_TO_DATE`, retour arrière ; lot invalide (quarantaine, run `FAILED`, alerte, aucun modèle) ; tag manuel refusé ; MLflow indisponible ; run orphelin d'un worker tué clos au redémarrage ; `main.py` et `predict.py` |

### Recette de bout en bout

`scripts/e2e.sh` sur une pile neuve sans planification, exécuté aussi par la CI : **réussie en
2 min 44 s**.

| Étape | Résultat observé |
|---|---|
| 1. Démarrage | archive vérifiée, 14 lots en attente, déploiements `bike-pipeline` et `bike-replay` servis |
| 2. Premier passage | v1 `production-ready` (MAE 59,7 contre 81,6 pour la baseline), sélectionnée, chargée par l'API |
| 3. API | `/predict` 200 avec version, `/predict/batch` 200, feedback 201 puis 409, entrée invalide 422 |
| 4. Lot corrompu | run `FAILED` en 0,6 s : `hum` hors plage ×24, `cnt` négatif ×1, somme incohérente ×1 ; lot et rapport en quarantaine ; alerte ; aucun modèle |
| 5. Deux nouveaux mois | v2 : MAE 37,2, gain de 37,7 % sur v1 → sélectionnée ; servie par l'API en moins de 15 s |
| 6. MLflow arrêté | échec explicite après 2 reprises (16,3 s), alerte, lot laissé en attente ; l'API continue de servir v2. Après redémarrage, v3 (MAE 41,2) est qualifiée mais **non sélectionnée** : moins bonne que v2 |
| 7. Retour arrière | `select_model.py --rollback` : v2 → v1 (`previous-champion`), l'API sert v1 |
| 8. Charge courte | Locust 15 s : 382 requêtes, 0 échec, p95 54 ms |
| 9. Traces | `api_requests` 391, `predictions` 947, `feedback` 81, `pipeline_runs` 5, `model_events` 3, `alerts` 2 ; Grafana et sa source de données opérationnels |

### Retrouver un modèle sans ouvrir le code

À partir d'un nom et d'un numéro de version, MLflow donne : le run d'origine ; les tags
`data.snapshot_sha256`, `data.until`, `code.git_revision`, `python` ; les artefacts `donnees/`
(snapshot exact), `code/` (sources, `pyproject.toml`, `uv.lock`), `config/` (configuration et
politique), `validation/` (rapports GX), `preprocessing/partitions.json` (empreintes du split),
`evaluation/rapport.json`, `evidence/` (preuves et contrôle de rechargement) et
`reports/qualification-*.json` (un rapport par évaluation) ; les jeux `train` et `qualification`
en entrée ; les tags de version `qualification`, `qualification.policy`, `qualification.reason`.

## 3. Suivi du modèle et décisions de mise en service

Les métriques servent à illustrer les décisions, pas à atteindre un score. Versions produites
par la recette (corpus gelé de 1 460 heures, cnt moyen ≈ 190) :

| Version | Données jusqu'au | MAE test interne | MAE qualification | MAE baseline | Qualification | Sélection |
|---|---|---:|---:|---:|---|---|
| v1 | 2012-02-29 | 25,6 | 59,7 | 81,6 | `production-ready` | champion (aucun en place) |
| v2 | 2012-04-30 | 31,9 | 37,2 | 78,4 | `production-ready` | champion (+37,7 %) |
| v3 | 2012-05-31 | 36,5 | 41,2 | 75,8 | `production-ready` | refusée : moins bonne que v2 |

L'exploration (`exploration.ipynb`, section 7) rejoue les mêmes fonctions sur des historiques
croissants : avec 2011 seul, aucun modèle ne passe le seuil (MAE 72 à 134, `yr = 1` jamais vu) ;
le seuil est franchi dès février 2012. Une version plus récente n'est pas forcément meilleure sur
le corpus (avril 2012 : 37,2 ; octobre 2012 : 44,2), d'où la comparaison systématique au champion.
En ligne, la MAE calculée sur les feedbacks (≈ 60 avec v1) est cohérente avec la MAE de
qualification de la version servie.

## 4. Tests de charge et dimensionnement

**Protocole.** Locust tourne dans le réseau Compose. Chaque utilisateur attend 0,5 à 1,5 s entre
deux actions : 80 % de prédictions unitaires (suivies d'un feedback dans 30 % des cas), 10 % de
lots de 24 heures, 10 % d'entrées invalides attendues en 422, soit ≈ 1,2 requête/s par utilisateur.
Pour chaque configuration, l'API est recréée (workers Uvicorn, limite CPU, threads OpenMP), puis
trois paliers de 45 s (50, 150, 300 utilisateurs) sont mesurés après la montée en charge. CPU et
mémoire du conteneur sont relevés par `docker stats` (CPU en % d'un cœur). Données brutes :
[loadtest/results.csv](loadtest/results.csv) ; script : `loadtest/benchmark.py`.

| Workers | vCPU | OpenMP | Utilisateurs | req/s | p50 (ms) | p95 (ms) | p99 (ms) | Échecs | CPU | RAM (Mio) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1 | 50 | 60,6 | 7 | 32 | 74 | 0 % | 31 % | 275 |
| 1 | 1 | 1 | 150 | 155,4 | 110 | 470 | 610 | 0 % | 90 % | 284 |
| 1 | 1 | 1 | 300 | 157,9 | 1 100 | 1 700 | 1 900 | 0 % | 98 % | 305 |
| 2 | 1 | 1 | 50 | 61,2 | 6 | 19 | 35 | 0 % | 31 % | 454 |
| 2 | 1 | 1 | 150 | 139,9 | 11 | 1 200 | 1 500 | 0 % | 75 % | 469 |
| 2 | 1 | 1 | 300 | 107,0 | 2 100 | 2 900 | 3 200 | 0 % | 101 % | 490 |
| 2 | 2 | 1 | 50 | 61,2 | 6 | 20 | 31 | 0 % | 29 % | 584 |
| 2 | 2 | 1 | 150 | **178,6** | **5** | **24** | **70** | 0 % | 67 % | 590 |
| 2 | 2 | 1 | 300 | 206,6 | 540 | 1 700 | 2 000 | 0 % | 195 % | 481 |
| 4 | 4 | 1 | 50 | 62,0 | 7 | 15 | 30 | 0 % | 32 % | 861 |
| 4 | 4 | 1 | 150 | 184,1 | 5 | 27 | 96 | 0 % | 80 % | 867 |
| 4 | 4 | 1 | 300 | 358,5 | 8 | 170 | 580 | 0 % | 189 % | 888 |
| 2 | 2 | 8 | 50 | 56,9 | 66 | 170 | 220 | 0 % | 201 % | 585 |
| 2 | 2 | 8 | 150 | 61,4 | 1 900 | 2 600 | 3 100 | 0 % | 205 % | 630 |
| 2 | 2 | 8 | 300 | 43,4 | 5 400 | 14 000 | 16 000 | 0 % | 207 % | 617 |

**Lecture.**

- **Aucune erreur** à aucun palier : en surcharge, le service ralentit (file d'attente) mais ne
  rejette pas de requête ; la latence est donc l'indicateur de saturation.
- **1 worker / 1 vCPU** sature vers 155 req/s (p95 470 ms dès 150 utilisateurs).
- **Plus de workers que de CPU est contre-productif** : 2 workers sur 1 vCPU donnent un p95 de
  1,2 s à 150 utilisateurs, contre 470 ms avec un seul worker.
- **2 workers / 2 vCPU** tient 179 req/s avec un p95 de 24 ms et sature vers 207 req/s.
- **4 workers / 4 vCPU** atteint 358 req/s, mais à p95 170 ms avec seulement 1,9 cœur occupé sur
  4 : la limite n'est plus le calcul de l'API mais les écritures PostgreSQL (2 à 3 insertions par
  prédiction) et le générateur de charge, qui partagent la même VM.
- **Le réglage OpenMP est décisif.** Par défaut, chaque worker lance autant de threads OpenMP que
  de cœurs visibles (8) pour prédire une seule ligne : avec la même configuration 2 workers /
  2 vCPU, le débit maximal tombe de 207 à 61 req/s et le p95 passe de 24 ms à 2,6 s à
  150 utilisateurs. `OMP_NUM_THREADS=1` est imposé dans `docker-compose.yml`, pour l'API comme
  pour le worker du pipeline (sans limite, l'ajustement du modèle y passe de ≈ 1 s à ≈ 2 min).
- **Mémoire** : 275 Mio pour un worker, puis ≈ 200 Mio par worker supplémentaire (modèle, MLflow, pandas).

**Recommandation chiffrée** (objectif : p95 < 100 ms, aucune erreur serveur, 30 % de marge sous
la saturation mesurée) :

| Charge visée | Configuration | Ressources | Appui mesuré |
|---|---|---|---|
| ≤ 50 req/s | 1 worker | 1 vCPU, 512 Mio | p95 32 ms à 61 req/s ; saturation 155 req/s |
| **≤ 150 req/s (défaut)** | **2 workers** | **2 vCPU, 1 Gio** | **p95 24 ms à 179 req/s ; saturation 207 req/s** |
| ≤ 250 req/s | 4 workers | 4 vCPU, 1,5 Gio | p95 27 ms à 184 req/s, 170 ms à 358 req/s |
| au-delà | plusieurs réplicas derrière un répartiteur, écriture des traces découplée (file) | — | la 4e configuration ne sature pas son CPU |

Dans tous les cas : **un worker par vCPU, `OMP_NUM_THREADS=1`, mémoire ≈ 250 Mio × workers +
marge**. La configuration par défaut de `docker-compose.yml` (2 workers, 2 vCPU, 1 Gio) applique
la recommandation centrale. Pour situer : prévoir les 24 prochaines heures de 500 stations est un
seul appel `/predict/batch` par heure ; c'est l'usage interactif (application, planification des
rééquilibrages) qui dimensionne le service.

## 5. Limites connues

- **Données rejouées** : le flux est simulé à partir d'un historique ; la météo utilisée est
  observée, alors qu'en production il faudrait des prévisions, moins précises.
- **Pas d'extrapolation** : `yr` ne vaut que 0 ou 1 ; une requête pour 2013 n'est pas exprimable.
  Un vrai service remplacerait `yr` par une tendance et réentraînerait en continu.
- **Dernier mois non appris** : le champion est entraîné jusqu'au mois qui précède son test
  interne ; un réentraînement final sur tout l'historique avant sélection est une évolution simple.
- **Publication non transactionnelle** : comme dans la correction, run, version et tags ne forment
  pas une transaction. Une version publiée dont la qualification échoue reste `pending` (non
  sélectionnable) ; `qualify.py` la reprend.
- **Contrôle de rechargement** : dans le flow, il recharge la version depuis le registre dans le
  même processus ; `qualify.py` le refait dans un nouveau processus.
- **Traces en mode dégradé** : si PostgreSQL est indisponible, l'API continue de répondre et
  journalise l'échec d'écriture ; ces traces sont perdues (pas de file d'attente).
- **Alertes non dédupliquées** : une panne durable produit une alerte par passage planifié
  (toutes les 2 minutes).
- **Mono-instance** : MLflow sur SQLite, PostgreSQL sans réplication ni sauvegarde, API, MLflow
  et Prefect sans authentification : acceptable en local uniquement.
- **Retours terrain simulés** : Locust renvoie le vrai `cnt` du corpus ; en production, la valeur
  observée arrive avec une heure de retard et pour une partie des prédictions seulement.
- **Mesures de charge indicatives** : générateur, API et PostgreSQL partagent la même VM ; les
  chiffres comparent des configurations entre elles, ils ne garantissent pas une capacité absolue.
- **Exécution locale** : `python atelier.py pipeline` et `python main.py` s'exécutent hors
  déploiement et contournent sa limite de concurrence ; utiliser `atelier.py trigger` quand la
  pile tourne.
