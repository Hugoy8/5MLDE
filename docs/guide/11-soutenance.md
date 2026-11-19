# 11. Préparer la soutenance

## Répartition de la parole (proposée dans le deck Figma)

| Partie du deck | Qui | Fichiers du guide à maîtriser |
|---|---|---|
| Titre, sommaire, timeline, démonstration | Hugo | [01](01-vue-ensemble.md) |
| Présentation, logiciels et outils, conclusion | Hugo et Adrien | — |
| Cahier des charges | Adrien | [01](01-vue-ensemble.md) (correspondance avec le sujet) |
| Partie 1 : code et reproductibilité | Hugo | [09](09-infrastructure-et-configuration.md), [10](10-tests-et-ci.md) |
| Partie 2 : données et qualité | Adrien | [02](02-donnees.md) |
| Partie 3 : orchestration | Hugo | [03](03-entrainement-et-tracabilite.md), [05](05-orchestration-et-alertes.md) |
| Partie 4 : traçabilité et modèles | Hugo | [03](03-entrainement-et-tracabilite.md), [04](04-qualification-et-mise-en-service.md) |
| Partie 5 : API, retours et supervision | Adrien | [06](06-api-et-retours.md), [07](07-supervision.md) |
| Partie 6 : charge et déploiement, limites | Adrien | [08](08-charge-et-dimensionnement.md) |

Les deux doivent pouvoir répondre sur tout : le jury interroge rarement celui qui vient de parler.

## Les cinq messages à faire passer

1. **On démontre une chaîne, pas un score** : le modèle est simple exprès ; les métriques servent
   à décider (publier, promouvoir, revenir en arrière).
2. **Rien n'entre sans contrôle** : données vérifiées par empreinte, lots validés avant le
   prétraitement, lot invalide mis en quarantaine, entraînement interrompu.
3. **Tout est traçable et réversible** : chaque version relie données, code, configuration,
   métriques et preuves ; sa mise en service suit des règles écrites ; le retour arrière tient en
   une commande.
4. **Les pannes sont prévues** : MLflow arrêté → échec explicite, reprises, alerte, l'API continue
   de servir.
5. **Le dimensionnement est mesuré** : 2 workers / 2 vCPU / 1 Gio pour ≤ 150 req/s, avec les
   mesures qui le justifient (et le piège OpenMP).

## Démo en direct (≈ 8 min)

Les slides avec captures servent de **secours** si la démo échoue.

### La veille

```sh
docker compose down -v
BIKESHARE_SCHEDULES=off docker compose up -d --build --wait
docker compose exec pipeline python atelier.py trigger        # v1 entraînée et servie
curl -s localhost:8000/model                                  # vérifier : version 1
```

Ouvrir à l'avance, chacun dans un onglet : Prefect (`:4200`), MLflow (`:5050`), Grafana (`:3000`),
Swagger (`:8000/docs`), et un terminal à la racine du dépôt.

> Démo sans planification : on déclenche chaque passage à la main (`trigger`), donc rien ne
> bouge sans nous. Avec la planification, le pipeline tournerait toutes les 2 min pendant l'oral.

### Le déroulé

| # | Action (terminal) | À montrer | Message |
|---|---|---|---|
| 1 | — | Prefect → Deployments : `bike-pipeline`, `bike-replay` | deux flows planifiables |
| 2 | `curl -si localhost:8000/predict -H 'content-type: application/json' -d '<EXAMPLE>'` | réponse avec `model_version` ; en-tête `x-model-version` | on sait toujours quelle version prédit |
| 3 | même requête avec `"hr": 25` | 422 détaillé | entrées validées, erreur expliquée et tracée |
| 4 | `docker compose exec pipeline python atelier.py inject-bad-batch` puis `… atelier.py trigger` | trigger en échec ; Prefect : run Failed + message ; Grafana : alerte | **incident 1** : lot invalide → quarantaine, pas d'entraînement |
| 5 | `… atelier.py replay --count 2` puis `… atelier.py trigger` | Prefect : graphe des 6 tâches, artefact de décision ; MLflow : v2 `production-ready`, alias `champion` | nouvelle version qualifiée et promue (+37,7 %) |
| 6 | `curl -s localhost:8000/model` (attendre ≤ 15 s) | version 2 | l'API suit l'alias sans redémarrage |
| 7 | `docker compose stop mlflow` puis `… atelier.py replay` puis `… atelier.py trigger` | Prefect : Retry 1/2, 2/2, Failed ; `curl /predict` répond toujours | **incident 2** : dépendance indisponible, l'API continue |
| 8 | `docker compose up -d mlflow` puis `… atelier.py trigger` | v3 qualifiée mais **non sélectionnée** | qualifiée ≠ promue : moins bonne que v2 |
| 9 | `docker compose exec pipeline python select_model.py --rollback --actor hugo --reason "démo"` | MLflow : alias `champion` sur v1, `previous-champion` sur v2 ; `/model` → 1 | retour arrière en une commande, tracé |
| 10 | Locust (`:8089`) : 50 utilisateurs pendant 30 s | Grafana : débit, latence p95, MAE en ligne, prédictions par version | supervision en direct |

`<EXAMPLE>` :
`{"season":3,"yr":1,"mnth":7,"hr":17,"holiday":0,"weekday":3,"workingday":1,"weathersit":1,"temp":0.74,"atemp":0.68,"hum":0.45,"windspeed":0.19}`

Les numéros de version et les MAE peuvent légèrement différer de ceux du deck si l'ordre des
lots change : commenter ce qu'on voit, pas ce qu'on a appris par cœur.

### Si quelque chose casse

| Problème | Réaction |
|---|---|
| `/ready` en 503 | aucun champion encore : relancer `atelier.py trigger` |
| Un service ne répond pas | `docker compose ps`, puis `docker compose up -d <service>` |
| Pas le temps | passer aux slides de captures (elles montrent exactement la recette) |

## Questions probables du jury

**Sur le projet et les données**

- *Pourquoi un modèle aussi simple ?* Le sujet n'évalue pas la performance. Le gradient boosting
  suffit à battre nettement la baseline, s'entraîne en 1,5 s et capture les non-linéarités.
- *Pourquoi une perte de Poisson ?* `cnt` est un comptage positif ; Poisson est adaptée et garantit
  des prédictions ≥ 0.
- *Comment avez-vous évité la fuite de cible ?* `casual + registered = cnt` : exclues des features,
  gardées pour contrôler les lots. `instant` et `dteday` non plus.
- *Pourquoi un split temporel ?* +65 % de demande entre 2011 et 2012 et une forte saisonnalité :
  un split aléatoire mélangerait passé et futur et surestimerait la performance.
- *Vos données sont rejouées, est-ce réaliste ?* C'est annoncé : le flux est simulé à partir d'un
  historique, chaque lot est une copie exacte des lignes d'origine. En production, la météo serait
  une prévision, moins précise.
- *Le corpus de qualification est-il un test final ?* Non, et on l'assume : il sert à sélectionner,
  donc ce n'est plus un test indépendant. Il garantit que toutes les versions sont comparées sur
  les mêmes heures.

**Sur la chaîne**

- *Que se passe-t-il si un lot est invalide ?* Quarantaine avec rapport, run MLflow `FAILED`,
  alerte, aucun entraînement ; l'API continue avec le champion. Le lot n'est jamais réessayé.
- *Et si MLflow tombe ?* Ingestion en échec explicite avant toute écriture, 2 reprises, alerte ;
  le lot attend ; l'API continue avec la version chargée ; le passage suivant rattrape.
- *Et si PostgreSQL tombe ?* L'API répond quand même ; les traces de cette période sont perdues et
  l'échec est journalisé. Limite assumée : il faudrait une file d'attente.
- *Deux exécutions simultanées ?* Impossible : `concurrency_limit=1` sur le déploiement.
- *Pourquoi Prefect plutôt qu'Airflow ou cron ?* Cron ne suit rien ; Airflow est lourd à opérer en
  local. Prefect apporte planification, reprises, hooks et interface avec un seul processus.
- *Les alertes arrivent où ?* Journal, table `alerts` visible dans Grafana, et webhook Slack ou
  Discord optionnel (`ALERT_WEBHOOK_URL`). Être honnête : le webhook n'est pas couvert par les
  tests ; le montrer branché sur Discord si possible.

**Sur les modèles et la mise en service**

- *Comment sait-on d'où vient un modèle ?* Version → run MLflow : empreinte du snapshot, révision
  Git, `uv.lock`, configuration, politique, rapports de validation, partitions, preuves.
- *Qu'est-ce qui empêche de promouvoir une mauvaise version ?* La politique (seuils, gain sur la
  baseline, segments météo, rechargement), puis la comparaison au champion (≥ 1 %). Un tag posé à
  la main ne suffit pas : la décision est recalculée depuis les preuves.
- *Pourquoi v3 n'est-elle pas en service alors qu'elle est qualifiée ?* Elle est moins bonne que v2
  sur le même corpus (41,2 contre 37,2). Plus récent ne veut pas dire meilleur.
- *Pourquoi des alias et pas les stages ?* Les stages sont dépréciés dans MLflow ; l'alias
  `champion` est la façon actuelle de désigner la version servie.
- *Pourquoi recharger le modèle pendant la qualification ?* Pour prouver que la version servie est
  exactement celle évaluée (écart ≤ 1e-6 sur 200 prédictions).
- *Pourquoi skops plutôt que pickle ?* Charger un pickle peut exécuter du code arbitraire ; skops
  ne charge que des types déclarés de confiance.

**Sur l'API, la supervision et la charge**

- *Comment savoir quelle version a produit une prédiction ?* En-tête `X-Model-Version`, champ
  `model_version` dans la réponse, colonne `model_version` de la table `predictions`.
- *Comment calculez-vous la performance en production ?* MAE en ligne : jointure des retours
  terrain avec les prédictions, par version (50,3 avec v1 pendant la recette).
- *Pourquoi 6,6 % d'erreurs dans Grafana ?* Ce sont 25 entrées invalides volontaires (422) et un
  retour en double (409) : des erreurs client. Erreurs 5xx : 0.
- *Pourquoi 2 workers et 2 vCPU ?* Mesuré : p95 24 ms à 179 req/s, saturation à 207 req/s ; un
  worker par vCPU ; plus de workers que de CPU dégrade tout.
- *C'est quoi le problème OpenMP ?* Chaque worker lançait 8 threads pour prédire une seule ligne :
  débit maximal divisé par 3,4. Corrigé avec `OMP_NUM_THREADS=1`.
- *Vos mesures sont-elles fiables ?* Comparatives, pas absolues : générateur, API et base
  partagent la même VM. À refaire sur l'infrastructure cible.

## Limites à assumer (avant que le jury les trouve)

Données rejouées et météo observée ; `yr` limité à 2011-2012 (pas d'extrapolation) ; traces
perdues si PostgreSQL tombe ; alertes non dédupliquées (une toutes les 2 min pendant une panne) ;
mono-instance sans authentification ; mesures de charge sur une seule VM ; le champion n'apprend
pas son dernier mois (test interne).

## Check-list de la veille

- [ ] pile neuve lancée, v1 servie, onglets ouverts
- [ ] commandes de la démo prêtes (copier-coller), `<EXAMPLE>` sous la main
- [ ] deck Figma ouvert sur la page 5MLDE, notes « À dire » relues
- [ ] chacun sait expliquer les 8 attendus du cahier des charges
- [ ] Docker Desktop avec assez de ressources (≥ 4 vCPU, 6 Go conseillés)
