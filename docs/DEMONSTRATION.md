# Scénario de démonstration

Toutes les commandes se lancent depuis la racine du dépôt. La démonstration part d'une pile
**vide** : aucune donnée, aucun run, aucun modèle. Les durées indiquées ont été mesurées en
répétition sur un Mac Apple Silicon (Docker Desktop, 8 vCPU, 6 Go).

Le dataset couvre 24 mois. Novembre et décembre 2012 forment le corpus de qualification gelé,
jamais rejoué. Restent 22 mois rejoués : le démarrage en livre 14 (janvier 2011 → février 2012),
puis chaque rejeu en livre un. Une fois octobre 2012 livré, `bike-replay` ne dépose plus rien et
les passages de `bike-pipeline` se terminent sans rien faire (« rien à faire »). Planifié toutes
les 10 minutes, le rejeu y arrive en 80 minutes environ ; le scénario ci-dessous consomme 4 mois.

## Préparer (la veille ou juste avant)

```sh
GIT_COMMIT=$(git rev-parse HEAD) docker compose build   # le commit est tracé dans chaque run MLflow
docker compose down -v                                  # repartir d'une pile vide
```

Sans `GIT_COMMIT`, le tag `code.git_revision` des runs vaut `dev` : Git n'est pas installé dans
l'image.

Dans le terminal de démonstration, définir l'heure d'exemple utilisée par les commandes `curl` :

```sh
EX='{"season":3,"yr":1,"mnth":7,"hr":17,"holiday":0,"weekday":3,"workingday":1,"weathersit":1,"temp":0.74,"atemp":0.68,"hum":0.45,"windspeed":0.19}'
```

Facultatif : renseigner `ALERT_WEBHOOK_URL` dans `.env` (webhook Discord ou Slack) pour voir les
alertes arriver en direct pendant les incidents.

Les dix sections représentent une quinzaine de minutes de commandes, attente du premier passage
comprise.

## Les liens à ouvrir

Tous ces liens ont été vérifiés sur une pile neuve. L'expérience MLflow `bike-demand` porte
toujours l'identifiant `1` sur une pile neuve ; les identifiants des passages Prefect et des runs
MLflow changent à chaque fois, on y accède en cliquant depuis les listes.

| Service | Lien | Ce qu'on y montre |
|---|---|---|
| Prefect | [Deployments](http://localhost:4200/deployments) | `bike-pipeline` (toutes les 2 min) et `bike-replay` (toutes les 10 min) |
| Prefect | [Runs](http://localhost:4200/runs) | tous les passages, leur état et leur durée ; un clic ouvre le détail |
| Prefect | [Décisions](http://localhost:4200/artifacts/key/bike-pipeline-decision) | une décision de qualification et de sélection par passage |
| MLflow | [Runs de l'expérience](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) | un run par entraînement, ses jeux de données et sa version enregistrée |
| MLflow | [Registre `bike-demand`](http://localhost:5050/#/models/bike-demand) | versions, tags de qualification, alias `champion` et `previous-champion` |
| MLflow | [Version 1](http://localhost:5050/#/models/bike-demand/versions/1) | une version : son run d'origine et ses tags (changer le numéro dans l'adresse) |
| Swagger | [Documentation de l'API](http://localhost:8000/docs) | le contrat de l'API ; essayer une route avec « Try it out » puis « Execute » |
| Swagger | [`POST /predict`](http://localhost:8000/docs#/default/predict_one_predict_post) · [`POST /feedback`](http://localhost:8000/docs#/default/feedback_feedback_post) · [`GET /model`](http://localhost:8000/docs#/default/model_info_model_get) | la route s'ouvre directement, exemple prérempli |
| Grafana | [Dashboard « Bike sharing — supervision MLOps »](http://localhost:3000/d/bikeshare-ops) | partie haute : le service ; partie basse : le pipeline |
| Locust | [Interface de charge](http://localhost:8089) | lancer un tir et suivre débit, latence et échecs |

Panneaux Grafana en plein écran (utiles pour les tableaux larges) :

| Panneau | Lien |
|---|---|
| Débit par code HTTP | [panel-8](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-8) |
| Latence des prédictions | [panel-9](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-9) |
| Prédictions par version du modèle | [panel-10](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-10) |
| MAE en ligne par version | [panel-11](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-11) |
| Dernières erreurs | [panel-12](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-12) |
| Exécutions du pipeline | [panel-20](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-20) |
| MAE sur le corpus de qualification par exécution | [panel-21](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-21) |
| Sélections et retours arrière | [panel-22](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-22) |
| Alertes | [panel-23](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-23) |

Réglages d'affichage, à faire une fois avant de commencer :

- **Prefect** : à la première visite, une fenêtre « Join the Prefect Community » couvre la page :
  cliquer sur **Skip**.
- **MLflow** : l'interface s'ouvre en mode « GenAI ». Cliquer sur **Model training** en haut à
  gauche, puis fermer le panneau « MLflow Assistant » à droite (bouton **Close**).
- **Grafana** : lecture anonyme, aucun identifiant à saisir (admin / admin pour modifier). Replier
  le menu latéral : ouvert, il tronque les titres et les colonnes. En plein écran, fermer le volet
  « View panel » à droite (×). Le dashboard affiche la dernière heure et se rafraîchit toutes les
  10 s.

## 0. Démarrage depuis zéro

```sh
docker compose up -d --wait
docker compose logs -f pipeline      # Ctrl-C pour quitter le suivi
curl -s localhost:8000/ready         # 503 tant qu'aucun modèle n'est servi
```

La pile est saine en **30 secondes** environ. Le worker télécharge l'archive UCI, vérifie ses
empreintes SHA-256 contre `data/manifest.json`, livre les 14 premiers mois dans `data/landing/`
puis sert les deux déploiements. Personne ne lance le premier entraînement : le premier passage
planifié démarre environ 2 minutes après le lancement et dure une douzaine de secondes. **Le
premier modèle est servi environ 3 minutes après `up`** (171 à 216 s en répétition).

Dans le navigateur, pendant l'attente :

1. [Prefect › Deployments](http://localhost:4200/deployments) : les deux déploiements, état
   « Ready », « Every 2 minutes » et « Every 10 minutes ». Rien n'est lancé à la main.
2. [MLflow › Runs](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) et
   [Grafana](http://localhost:3000/d/bikeshare-ops) : encore vides.
3. [Prefect › Runs](http://localhost:4200/runs) : rafraîchir jusqu'à voir apparaître le premier
   passage de `bike-pipeline`, lancé par la planification.
4. [Swagger › `GET /model`](http://localhost:8000/docs#/default/model_info_model_get) : « Try it
   out » puis « Execute » ; 503 avant le premier passage, puis la version 1.

Pour ne pas attendre, on peut lancer le passage soi-même :
`docker compose exec pipeline python atelier.py trigger`. Si le passage planifié arrive en même
temps, il attend sa place (`concurrency_limit=1`) puis ne trouve plus rien à faire.

Une fois v1 servie, **mettre la planification en pause** pour garder la main sur la suite :

```sh
docker compose exec pipeline prefect deployment schedule pause --all
```

Réponse : `Paused 2 deployment schedule(s).` Les exécutions planifiées disparaissent de Prefect ;
la section 8 la réactive.

## 1. Fonctionnement nominal

### Le pipeline

Dans le navigateur :

1. [Prefect › Runs](http://localhost:4200/runs) : cliquer sur le passage terminé. En haut, le
   graphe montre six tâches dans l'ordre : `ingestion`, `pretraitement`, `entrainement`,
   `evaluation`, `qualification`, `selection`. Onglet **Logs** : la dernière ligne donne le
   verdict, `Version 1 : production-ready, sélection=True`. Onglet **Task Runs** : la durée de
   chaque tâche (l'entraînement prend environ une seconde).
2. [Prefect › Décisions](http://localhost:4200/artifacts/key/bike-pipeline-decision) : cliquer sur
   l'entrée la plus récente. Titre `bike-demand v1 : production-ready`, lots intégrés, MAE, puis
   chaque contrôle de la politique avec OK ou KO.
3. [MLflow › Runs](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) : le
   run `entrainement-AAAAMMJJTHHMMSSZ`, ses jeux `train` et `qualification`, et le lien
   `bike-demand v1`. Cliquer sur le nom du run. Onglet **Overview** :
   - **Metrics (16)** : modèle et baseline sur le test interne et sur le corpus gelé
     (`test.mae`, `test.baseline_mae`, `validation.mae`, `validation.r2`…) ;
   - **Parameters (19)** : données (`data.rows`, `data.snapshot_sha256`, `data.first_month`,
     `data.last_month`), split (`preprocess.*`), hyperparamètres et graine (`model.*`), baseline ;
   - **Datasets** : `train` et `qualification`, avec leur empreinte ;
   - **Tags** : `data.snapshot_sha256`, `data.until`, `code.git_revision`, `python`, `reload : ok`,
     `qualification : production-ready` ;
   - **Registered models** : `bike-demand v1`.

   Onglet **Artifacts** : `donnees/` (snapshot exact), `code/` (sources et `uv.lock`), `config/`,
   `validation/` (rapports Great Expectations), `preprocessing/`, `evaluation/`, `evidence/`,
   `reports/` (un rapport par qualification).
4. [MLflow › Registre](http://localhost:5050/#/models/bike-demand) : la version 1 porte les tags
   `qualification : production-ready`, `qualification.policy : bike-qualification@1.0.0`,
   `qualification.reason`, `qualification.report`, et l'alias `@ champion`.

Relancer le pipeline sans nouveau lot ne refait rien :

```sh
docker compose exec pipeline python atelier.py trigger
```

Le passage se termine en moins d'une seconde (`COMPLETED`). Dans
[Prefect › Runs](http://localhost:4200/runs), son onglet Logs indique
`Aucun lot reçu et snapshot déjà entraîné : rien à faire.` ; dans
[MLflow](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning), aucun
nouveau run.

### L'API

```sh
curl -s -i localhost:8000/predict -H 'content-type: application/json' -d "$EX"
```

Réponse 200 : `{"prediction_id":"…","predicted_cnt":611.49,"model_name":"bike-demand","model_version":"1"}`,
avec les en-têtes `x-model-version: 1` et `x-request-id`. On sait toujours quelle version a
répondu. Par lot (1 à 1 000 heures) :

```sh
curl -s localhost:8000/predict/batch -H 'content-type: application/json' -d "{\"instances\":[$EX,$EX]}"
```

Retour terrain : la valeur observée pour une prédiction (remplacer l'identifiant) :

```sh
curl -s -w ' [%{http_code}]\n' localhost:8000/feedback -H 'content-type: application/json' \
  -d '{"prediction_id":"4fced14a-1d05-4047-b61d-fc3d2a6a5e7a","actual_cnt":580}'
```

Première fois : 201 `recorded`. La même commande rejouée : 409 (« Un retour existe déjà pour la
prédiction … »). Un identifiant inconnu : 404.

Entrées invalides, toutes refusées en 422 avec le détail du champ fautif :

```sh
curl -s localhost:8000/predict -H 'content-type: application/json' -d "${EX/\"hr\":17/\"hr\":25}"          # hors plage
curl -s localhost:8000/predict -H 'content-type: application/json' -d "${EX/\"weekday\":3/\"weekday\":0}"  # workingday incohérent
curl -s localhost:8000/predict -H 'content-type: application/json' -d "${EX/\}/,\"station\":12\}}"         # champ inconnu
```

Tout est tracé, erreurs comprises :

```sh
docker compose exec postgres psql -U bikeshare -c \
  "SELECT path, status_code, n_items, model_version, round(latency_ms::numeric, 1) AS ms, left(error, 60) AS error
   FROM api_requests ORDER BY created_at DESC LIMIT 6"
```

Dans le navigateur :

1. [Swagger › `POST /predict`](http://localhost:8000/docs#/default/predict_one_predict_post) : la
   même prédiction sans terminal. « Try it out », « Execute » : la réponse et ses en-têtes
   `x-model-version` et `x-request-id` s'affichent. Remplacer `"hr": 17` par `25` et relancer :
   422 avec le champ fautif.
2. [Swagger › `POST /feedback`](http://localhost:8000/docs#/default/feedback_feedback_post) :
   coller le `prediction_id` obtenu, puis exécuter deux fois : 201, puis 409.
3. [Grafana](http://localhost:3000/d/bikeshare-ops), partie « Service de prédiction » :
   « Requêtes », « Taux d'erreur » (les 422 et 409 comptent, ce sont des erreurs client),
   « Erreurs 5xx » à 0, « Version servie » v1, « MAE en ligne » (calculée sur les retours
   terrain), puis le tableau
   [Dernières erreurs](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-12) avec le message
   de chaque 422.

## 2. Incident : un lot de données invalide

```sh
docker compose exec pipeline python atelier.py inject-bad-batch
docker compose exec pipeline python atelier.py trigger
```

La première commande dépose le mois suivant (`hour-2012-03-corrupt.csv`) avec l'humidité en
pourcentage sur 24 heures (`hum` × 100) et un comptage négatif. La seconde échoue :

```text
… : FAILED — Flow run encountered an exception: ValidationError: Lot(s) non conforme(s) mis en
quarantaine : hour-2012-03-corrupt.csv. Entraînement interrompu. hour-2012-03-corrupt.csv →
expect_column_values_to_be_between(hum) x24 ; expect_column_values_to_be_between(cnt) x1 ;
cnt = casual + registered() x1. Rapport : /data/diagnostics/validation-rejet-….json
```

Le lot est en quarantaine avec son rapport : `docker compose exec pipeline ls /data/rejected`.

Dans le navigateur :

1. [Prefect › Runs](http://localhost:4200/runs) : le passage est **Failed** en 0,6 s. En l'ouvrant,
   seule la tâche `ingestion` apparaît, en échec ; les tâches suivantes ne sont pas lancées.
   Onglet Logs : le détail des contrôles en échec. Aucune nouvelle tentative : rejouer un lot
   invalide ne le rendrait pas valide (les reprises ne visent que l'indisponibilité de MLflow).
2. [MLflow › Runs](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) : un
   run en échec (tag `batches : hour-2012-03-corrupt.csv`), sans modèle ;
   [le registre](http://localhost:5050/#/models/bike-demand) n'a toujours qu'une version.
3. [Grafana](http://localhost:3000/d/bikeshare-ops), partie « Pipeline d'entraînement » :
   « Runs en échec » à 1, la ligne `FAILED` et son message dans
   [Exécutions du pipeline](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-20), et
   l'alerte dans le tableau [Alertes](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-23).
4. [Swagger › `GET /model`](http://localhost:8000/docs#/default/model_info_model_get) : l'API sert
   toujours la version 1.

Reprise : le mois corrompu n'est pas consommé. Le prochain rejeu relivre mars 2012, propre (section
suivante).

## 3. Nouvelles données, nouvelle version

```sh
docker compose exec pipeline python atelier.py replay --count 2   # mars (propre) et avril 2012
docker compose exec pipeline python atelier.py trigger
curl -s localhost:8000/model
```

Le passage dure environ 6 s. v2 est entraînée jusqu'au 30 avril 2012 : MAE de 37,2 sur le corpus
gelé, contre 59,7 pour v1 et 78,4 pour la baseline. Elle est `production-ready` et améliore le
champion de 37,7 % (au moins 1 % exigé) : elle devient `champion`. L'API sert v2 **sans
redémarrage**, au plus tard 15 s après (`MODEL_REFRESH_SECONDS`) ; 8 s en répétition.

Dans le navigateur :

1. [Prefect › Décisions](http://localhost:4200/artifacts/key/bike-pipeline-decision) : la nouvelle
   entrée, `bike-demand v2 : production-ready`, lots `hour-2012-03.csv` et `hour-2012-04.csv`,
   « Sélection : champion », et le détail des contrôles (seuils, gain sur la baseline, segments
   météo, rechargement).
2. [MLflow › Registre](http://localhost:5050/#/models/bike-demand) : deux versions ; l'alias
   `@ champion` est passé sur v2 et `@ previous-champion` sur v1.
   [MLflow › Runs](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) :
   cocher les deux runs terminés puis « Compare » pour mettre leurs métriques côte à côte.
3. [Grafana](http://localhost:3000/d/bikeshare-ops) :
   [Sélections et retours arrière](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-22)
   montre v1 → v2 avec le gain ;
   [MAE sur le corpus par exécution](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-21)
   la baisse de l'erreur. « Champion » passe à v2 tout de suite ; « Version servie » suit la
   dernière requête tracée, elle passe à v2 dès la première requête servie par v2 (par exemple
   le `curl /model` ci-dessus, une fois l'alias relu).

## 4. Incident : MLflow indisponible

```sh
docker compose stop mlflow
docker compose exec pipeline python atelier.py replay             # mai 2012
docker compose exec pipeline python atelier.py trigger
curl -s localhost:8000/ready
curl -s localhost:8000/predict -H 'content-type: application/json' -d "$EX"
curl -s localhost:8000/model
```

Le passage échoue en 16 s environ, après deux nouvelles tentatives à 5 s d'intervalle :
`TrackingError: MLflow injoignable sur http://mlflow:5000 : aucun run créé, aucun modèle publié.`
L'alerte arrive. Le lot de mai reste dans `data/landing/` : rien n'est perdu. L'API reste prête et
continue de prédire avec le modèle déjà en mémoire (v2) ; `/model` affiche `last_refresh_error`
dès la relecture suivante de l'alias, au plus tard 15 s après l'arrêt.

Dans le navigateur, pendant la panne :

1. [MLflow](http://localhost:5050/#/models/bike-demand) ne répond plus.
2. [Prefect › Runs](http://localhost:4200/runs) : le passage en **Failed** ; en l'ouvrant, la
   tâche `ingestion` est passée par deux nouvelles tentatives (Retrying) avant l'échec. Onglet
   Logs : le message `MLflow injoignable`.
3. [Swagger › `POST /predict`](http://localhost:8000/docs#/default/predict_one_predict_post) :
   « Execute » répond toujours 200 avec la version 2.
   [`GET /model`](http://localhost:8000/docs#/default/model_info_model_get) : `last_refresh_error`
   renseigné.
4. [Grafana › Alertes](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-23) : l'alerte
   « MLflow injoignable ».

```sh
docker compose up -d --wait mlflow                                # ≈ 10 s
docker compose exec pipeline python atelier.py trigger
```

Le lot de mai est traité : v3 est `production-ready` (MAE 41,2) mais **non promue**, car moins
bonne que v2.

Dans le navigateur, après le retour de MLflow :

1. [Prefect › Décisions](http://localhost:4200/artifacts/key/bike-pipeline-decision) : la
   dernière entrée, `bike-demand v3 : production-ready`, avec
   `Sélection : alias inchangé (Refus : la version 3 n'améliore le champion v2 que de -10.80 % …)`.
2. [MLflow › Registre](http://localhost:5050/#/models/bike-demand) : trois versions ; v3 taguée
   `production-ready` mais sans alias. Être qualifiée est nécessaire, pas suffisant.

## 5. Règles de mise en service et retour arrière

```sh
docker compose exec pipeline python qualify.py --version 3
docker compose exec pipeline python select_model.py --version 3 --actor hugo --reason "essai"
```

La qualification est rejouée depuis le registre et produit un nouveau rapport
(`{"tag": "production-ready", "motifs": []}`). La promotion manuelle est refusée :

```text
Refus : la version 3 n'améliore le champion v2 que de -10.80 % (minimum 1.0 %). Alias inchangé.
```

Une version `rejected` ou `pending` est refusée de la même façon (« n'est pas qualifiée ») : un
tag posé à la main ne suffit pas, la décision est recalculée depuis les preuves.

Retour arrière, si on constate une régression en production :

```sh
docker compose exec pipeline python select_model.py --rollback --actor hugo --reason "régression constatée"
curl -s localhost:8000/model
```

Réponse : `Alias champion → bike-demand v1 (précédent : 2)`. L'API sert v1 au plus tard 15 s
après (14 s en répétition), sans redémarrage. Relancé, `--rollback` revient à v2 : il échange
`champion` et `previous-champion`.

Dans le navigateur :

1. [MLflow › Version 3](http://localhost:5050/#/models/bike-demand/versions/3) : le tag
   `qualification.report` pointe vers le nouveau rapport ; dans le run d'origine, onglet
   Artifacts, dossier `reports/` : un rapport par qualification, jamais écrasé.
2. [MLflow › Registre](http://localhost:5050/#/models/bike-demand) après le retour arrière :
   `@ champion` sur v1, `@ previous-champion` sur v2.
3. [Swagger › `GET /model`](http://localhost:8000/docs#/default/model_info_model_get) : version 1.
4. [Grafana › Sélections et retours arrière](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-22) :
   la ligne `rollback`, v2 → v1, avec l'auteur `hugo` et le motif ; « Champion » repasse à v1,
   « Version servie » aussi dès la requête suivante.

## 6. Incident : PostgreSQL indisponible

```sh
docker compose stop postgres
curl -s -i localhost:8000/ready
curl -s -i localhost:8000/predict -H 'content-type: application/json' -d "$EX"
curl -s -w ' [%{http_code}]\n' localhost:8000/feedback -H 'content-type: application/json' \
  -d '{"prediction_id":"00000000-0000-0000-0000-000000000001","actual_cnt":3}'
docker compose logs api --since 1m
```

L'API reste prête et prédit (200, avec `x-request-id`) : la disponibilité du service passe avant
la trace. Les traces de cette période sont perdues ; les journaux de l'API le disent
(`Trace non enregistrée dans api_requests : (psycopg.OperationalError) …`,
`Prédictions non tracées : …`). Un retour terrain ne peut pas être enregistré : 503
`Stockage des retours indisponible`.

Dans le navigateur, pendant la panne :

1. [Swagger › `POST /predict`](http://localhost:8000/docs#/default/predict_one_predict_post) :
   toujours 200.
2. [Prefect](http://localhost:4200/runs) : son interface est en erreur, car il partage la même
   instance PostgreSQL ; `atelier.py trigger` échoue aussi.
3. [Grafana](http://localhost:3000/d/bikeshare-ops) : les panneaux ne se chargent plus (même base).

```sh
docker compose start postgres
```

Les traces reprennent dès la requête suivante, sans redémarrer l'API ; Prefect et Grafana
reviennent seuls. Dans [Grafana](http://localhost:3000/d/bikeshare-ops), les requêtes faites pendant
la panne n'apparaissent pas. C'est une limite assumée (voir la synthèse) : il faudrait une file
d'attente pour ne rien perdre.

## 7. Charge et supervision

Ouvrir [Locust](http://localhost:8089) : « Number of users (peak concurrency) » à **20**,
« Ramp up (users started/second) » à **10** ; « Host » est déjà renseigné (`http://api:8000`).
Cliquer sur **START**, puis suivre les onglets « Statistics » et « Charts ». Arrêter le tir avec
**STOP** au bout de 30 s à une minute.

Chaque utilisateur envoie environ une requête par seconde : 80 % de prédictions sur des heures
réelles du corpus gelé, suivies dans 30 % des cas du **vrai** nombre de locations en feedback ;
10 % de lots de 24 heures ; 10 % d'entrées invalides attendues en 422 (Locust les compte comme
réussies).

Dans [Grafana](http://localhost:3000/d/bikeshare-ops), pendant le tir :

1. [Débit par code HTTP](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-8) : les 200 et
   les 422 volontaires.
2. [Latence des prédictions](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-9) : le p95
   reste de l'ordre de quelques dizaines de millisecondes.
3. [Prédictions par version du modèle](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-10) :
   la version servie.
4. [MAE en ligne par version](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-11) : elle se
   remplit avec de vraies valeurs observées et se compare à la MAE de qualification de la version
   servie.
5. En haut du dashboard : le « Taux d'erreur » monte vers 10 % (les 422 volontaires) alors que les
   « Erreurs 5xx » restent à 0.

Même tir sans interface, avec un résumé chiffré :

```sh
docker compose run --rm --no-deps locust -f /mnt/locust/locustfile.py --host http://api:8000 \
  --headless -u 20 -r 10 -t 30s --only-summary
```

En répétition : 722 requêtes en 30 s, 0 échec, p95 de 34 ms sur `/predict`, 146 feedbacks. La
campagne complète qui fonde le dimensionnement (`uv run --locked python loadtest/benchmark.py`,
environ 17 minutes) ne se joue pas en direct : ses résultats sont dans la synthèse.

## 8. Incident : le worker tué en plein passage

```sh
docker compose exec pipeline python atelier.py replay             # juin 2012
docker compose exec -d pipeline python atelier.py trigger
until curl -s -X POST localhost:4200/api/flow_runs/filter -H 'content-type: application/json' \
  -d '{"flow_runs":{"state":{"type":{"any_":["RUNNING"]}}}}' | grep -q '"id"'; do sleep 0.5; done
sleep 2 && docker compose kill pipeline
```

La boucle attend que le passage soit en cours, puis le conteneur du worker est tué comme lors d'un
plantage (OOM, redémarrage de Docker). Un passage ne dure que quelques secondes : tué à la main
au hasard, le conteneur s'arrêterait le plus souvent avant ou après.

Dans le navigateur, worker arrêté :

1. [Prefect › Runs](http://localhost:4200/runs) : le passage reste **Running**, indéfiniment.
2. [MLflow › Runs](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) : le
   run ouvert par l'ingestion reste en cours. Rien ne peut savoir que le processus est mort.

```sh
docker compose start pipeline
```

Au redémarrage (≈ 10 s), le worker repère ce passage orphelin et le clôt. Sans cette reprise, le
passage fantôme garderait l'unique place de concurrence de `bike-pipeline` et bloquerait tous les
suivants.

Dans le navigateur, après le redémarrage :

1. [Prefect › Runs](http://localhost:4200/runs) : le passage est **Crashed**, avec le motif
   `worker arrêté pendant l'exécution : run orphelin clos au redémarrage`.
2. [MLflow › Runs](http://localhost:5050/#/experiments/1/runs?workflowType=machine_learning) : le
   run est clos en **Killed**.
3. [Grafana](http://localhost:3000/d/bikeshare-ops) : « Runs en échec » augmente, la ligne dans
   [Exécutions du pipeline](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-20) et l'alerte
   dans [Alertes](http://localhost:3000/d/bikeshare-ops?viewPanel=panel-23).

```sh
docker compose exec pipeline python atelier.py trigger
```

Le passage suivant repart normalement (≈ 15 s) et entraîne sur le lot de juin, qu'il ait été
intégré avant l'arrêt ou soit resté en attente dans `data/landing/`.

## 9. Retour à la planification automatique

Le redémarrage du worker a réenregistré les déploiements avec leur planification (sans
redémarrage, le même effet s'obtient avec
`docker compose exec pipeline prefect deployment schedule resume --all`).

Dans le navigateur, sans aucune commande :

1. [Prefect › Deployments](http://localhost:4200/deployments) : les deux planifications sont
   actives ; dans [Runs](http://localhost:4200/runs), les prochaines exécutions réapparaissent.
2. Toutes les 2 minutes, un passage de `bike-pipeline` (rien à faire tant qu'aucun lot n'arrive) ;
   au plus tard 10 minutes après, `bike-replay` livre un nouveau mois et le passage suivant
   entraîne, qualifie et compare la nouvelle version au champion.
3. [Prefect › Décisions](http://localhost:4200/artifacts/key/bike-pipeline-decision) et
   [MLflow › Registre](http://localhost:5050/#/models/bike-demand) : la nouvelle version n'est
   promue que si elle améliore le champion d'au moins 1 %. En répétition, mars 2012 livré
   automatiquement a produit une version qualifiée mais non promue (+0,8 % seulement).

## Si quelque chose casse

| Symptôme | Réaction |
|---|---|
| `/ready` répond 503 | Aucun champion encore : `docker compose exec pipeline python atelier.py trigger`. |
| Un service ne répond pas | `docker compose ps`, puis `docker compose up -d --wait <service>`. |
| `up --wait` signale une erreur de connexion à Docker | Docker Desktop a redémarré : `docker compose ps`, puis `docker compose up -d --wait`. |
| `atelier.py trigger` ne rend pas la main | Un passage occupe la place : regarder [Prefect › Runs](http://localhost:4200/runs). |
| Une page MLflow semble vide | Vérifier que le mode **Model training** est sélectionné en haut à gauche. |
| Plus aucun mois à livrer | `docker compose down -v`, puis reprendre à la section 0. |

Toute la démonstration, incidents compris, est aussi automatisée et vérifiée par
[scripts/e2e.sh](../scripts/e2e.sh) (voir le README).
