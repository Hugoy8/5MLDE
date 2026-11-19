# 6. API de prédiction et retours terrain

Fichiers : `api/main.py`, `api/schemas.py`, `predict.py`, `src/db.py`.

## Rôle

FastAPI sert la version portée par l'alias **`champion`** du registre MLflow, valide strictement
les entrées, renvoie la version utilisée dans chaque réponse et **trace chaque appel** dans
PostgreSQL. Elle tourne avec **2 workers Uvicorn** par défaut (voir [08](08-charge-et-dimensionnement.md)).

## Le modèle servi : `ChampionModel`

- au démarrage, un thread charge la version de l'alias `champion` ;
- il **vérifie l'alias toutes les 15 s** (`MODEL_REFRESH_SECONDS=15` dans Compose ; 30 s par
  défaut dans le code) ; si l'alias pointe vers une autre version, il la charge ;
- **chaque worker Uvicorn suit l'alias de son côté** : une sélection ou un retour arrière
  s'applique partout, sans redémarrage (un endpoint de rechargement n'aurait touché qu'un
  worker) ;
- si MLflow est injoignable, l'erreur est mémorisée (`last_error`) et **la version déjà chargée
  continue d'être servie** ;
- tant qu'aucune version n'a jamais été chargée : `/ready` et les prédictions répondent **503**.

## Le contrat d'entrée (`api/schemas.py`)

`HourFeatures` décrit une heure, codée comme dans le jeu UCI :

| Champ | Type | Plage | Sens |
|---|---|---|---|
| `season` | entier | 1-4 | saison (codage UCI) |
| `yr` | entier | 0-1 | 0 = 2011, 1 = 2012 |
| `mnth` | entier | 1-12 | mois |
| `hr` | entier | 0-23 | heure |
| `holiday` | entier | 0-1 | jour férié |
| `weekday` | entier | 0-6 | 0 = dimanche |
| `workingday` | entier | 0-1 | jour ouvré |
| `weathersit` | entier | 1-4 | 1 dégagé … 4 fortes intempéries |
| `temp` | réel | 0-1 | température / 41 °C |
| `atemp` | réel | 0-1 | température ressentie / 50 °C |
| `hum` | réel | 0-1 | humidité / 100 |
| `windspeed` | réel | 0-1 | vent / 67 |

Règles en plus des plages :

- **mode strict** : `"17"` (texte) est refusé là où un entier est attendu ;
- **champs inconnus refusés** (`extra="forbid"`) : une faute de frappe ne passe pas inaperçue ;
- **`workingday` doit être cohérent** : 1 seulement si ni férié ni samedi/dimanche ;
- `/predict/batch` : **1 à 1 000 heures** par appel ;
- `/feedback` : `prediction_id` au format UUID, `actual_cnt` entier ≥ 0.

## Les routes

| Méthode | Route | Réponse | Codes |
|---|---|---|---|
| POST | `/predict` | `prediction_id`, `predicted_cnt`, `model_name`, `model_version` | 200, 422, 503 |
| POST | `/predict/batch` | `model_name`, `model_version`, liste de prédictions | 200, 422, 503 |
| POST | `/feedback` | confirmation | 201, 404 (prédiction inconnue), 409 (doublon), 422, 503 (stockage indisponible) |
| GET | `/model` | nom, version, alias, `run_id`, date de chargement, dernière erreur | 200, 503 |
| GET | `/health` | vivacité du processus (sert au healthcheck Docker) | 200 |
| GET | `/ready` | un modèle est-il chargé ? | 200, 503 |

Les prédictions sont arrondies à 2 décimales et bornées à 0 (déjà garanti par la perte de Poisson).

## Exemples réels

```text
POST /predict
{"season":3,"yr":1,"mnth":7,"hr":17,"holiday":0,"weekday":3,"workingday":1,
 "weathersit":1,"temp":0.74,"atemp":0.68,"hum":0.45,"windspeed":0.19}

HTTP/1.1 200 OK
x-request-id: dcc7874a-…
x-model-version: 1
{"prediction_id":"47671ce5-…","predicted_cnt":611.49,"model_name":"bike-demand","model_version":"1"}
```

```text
POST /predict   (… "hr": 25 … "hum": 45 …)

HTTP/1.1 422 Unprocessable Entity
{"error":"validation","detail":[
  {"type":"less_than_equal","loc":["body","hr"],"msg":"Input should be less than or equal to 23","input":25},
  {"type":"less_than_equal","loc":["body","hum"],"msg":"Input should be less than or equal to 1","input":45}]}
```

## La traçabilité de chaque appel

Un **middleware** entoure toutes les requêtes :

1. génère un `request_id` (UUID) ;
2. mesure la durée ;
3. si une exception imprévue survient : réponse **500** `{"error": "internal", "request_id": …}`,
   le détail va dans les journaux et dans la trace ;
4. ajoute les en-têtes **`X-Request-ID`** et **`X-Model-Version`** à la réponse ;
5. écrit une ligne dans **`api_requests`** : méthode, route, statut, latence, version, nombre
   d'heures prédites, message d'erreur.

`/health`, `/ready`, `/docs`, `/openapi.json` ne sont pas tracés (bruit des healthchecks).

Chaque prédiction est aussi écrite dans **`predictions`** : entrées, sortie, nom et version du
modèle, `request_id`. Un 422 est tracé avec le détail des champs fautifs dans `error`.

**Les traces sont « best effort »** : si PostgreSQL est indisponible, la prédiction est quand même
servie et l'échec d'écriture est journalisé. Le service passe avant la trace (limite assumée :
ces traces sont perdues, il n'y a pas de file d'attente).

## Les retours terrain (`/feedback`)

Le client renvoie plus tard la valeur réellement observée :

```sh
curl -s localhost:8000/feedback -H 'content-type: application/json' \
  -d '{"prediction_id":"<id renvoyé par /predict>","actual_cnt":580}'
```

- prédiction inconnue → **404** ;
- deuxième retour pour la même prédiction → **409** (contrainte d'unicité en base) ;
- le retour est relié à la prédiction, donc **à la version qui l'a produite**.

C'est ce qui permet la **MAE en ligne par version** dans Grafana : l'écart moyen entre prédit et
observé, sur les retours reçus. Avec v1 : 50,3 sur 64 retours pendant la recette, cohérent avec sa
MAE de qualification (59,7).

En démo, c'est Locust qui renvoie le vrai `cnt` du corpus pour 30 % des prédictions. En
production, la valeur observée arriverait avec une heure de retard et pour une partie des
prédictions seulement.

## Prédiction par lot hors API (`predict.py`)

```sh
uv run --locked python predict.py --input heures.csv --output predictions.csv
```

Lit un CSV aux colonnes du jeu UCI, **applique le même contrat** (`HourFeatures`), charge
`models:/bike-demand@champion` (ou `--model-uri`) et écrit les prédictions avec l'URI du modèle
utilisé. Usage typique : prévoir les 24 prochaines heures en une fois.

## À essayer

```sh
open http://localhost:8000/docs                      # Swagger : tester les routes
curl -s localhost:8000/model
curl -si localhost:8000/predict -H 'content-type: application/json' \
  -d '{"season":3,"yr":1,"mnth":7,"hr":17,"holiday":0,"weekday":6,"workingday":1,"weathersit":1,"temp":0.74,"atemp":0.68,"hum":0.45,"windspeed":0.19}'
# → 422 : workingday incohérent avec weekday=6 (samedi)
```
