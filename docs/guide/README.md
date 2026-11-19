# Guide du projet : comprendre la chaîne de bout en bout

Ce guide explique **comment le projet fonctionne et pourquoi il est construit ainsi**, fichier par
fichier et étape par étape. Il complète les documents existants sans les répéter :

| Document | Sert à |
|---|---|
| [README.md](../../README.md) | installer, lancer, commandes de démonstration |
| [docs/SYNTHESE.md](../SYNTHESE.md) | livrable : choix, preuves d'intégration, résultats de charge, limites |
| [docs/DEMONSTRATION.md](../DEMONSTRATION.md) | scénario de démonstration en direct, depuis une pile vide |
| [data/PROVENANCE.md](../../data/PROVENANCE.md) | source, licence, citation, rejeu |
| [data/DICTIONNAIRE.md](../../data/DICTIONNAIRE.md) | signification et usage de chaque colonne |
| [exploration.ipynb](../../exploration.ipynb) | analyse qui justifie le split, la baseline, le modèle et les seuils |
| **ce guide** | comprendre le code et le fonctionnement, préparer la soutenance |

## Parcours de lecture

Lire dans l'ordre la première fois ; ensuite, chaque fichier se lit seul.

| # | Fichier | Question à laquelle il répond | Partie du deck | Qui présente |
|---|---|---|---|---|
| 1 | [01-vue-ensemble.md](01-vue-ensemble.md) | Que fait le projet, avec quels services, et que devient un lot de données ? | Architecture | Hugo |
| 2 | [02-donnees.md](02-donnees.md) | D'où viennent les données, comment sont-elles rejouées et contrôlées ? | Données et qualité | Adrien |
| 3 | [03-entrainement-et-tracabilite.md](03-entrainement-et-tracabilite.md) | Comment le modèle est-il entraîné, évalué, et que garde MLflow ? | Orchestration, Traçabilité | Hugo |
| 4 | [04-qualification-et-mise-en-service.md](04-qualification-et-mise-en-service.md) | Quand une version devient-elle champion, et comment revenir en arrière ? | Traçabilité et modèles | Hugo |
| 5 | [05-orchestration-et-alertes.md](05-orchestration-et-alertes.md) | Qui déclenche quoi, que se passe-t-il en cas de panne ? | Orchestration | Hugo |
| 6 | [06-api-et-retours.md](06-api-et-retours.md) | Comment l'API sert le modèle, valide les entrées et trace les appels ? | API, retours | Adrien |
| 7 | [07-supervision.md](07-supervision.md) | Que montre le dashboard Grafana et d'où viennent les chiffres ? | Supervision | Adrien |
| 8 | [08-charge-et-dimensionnement.md](08-charge-et-dimensionnement.md) | Comment la charge a été mesurée et quelles ressources recommander ? | Charge et déploiement | Adrien |
| 9 | [09-infrastructure-et-configuration.md](09-infrastructure-et-configuration.md) | Docker, Compose, variables d'environnement, exécution locale | Reproductibilité | Hugo |
| 10 | [10-tests-et-ci.md](10-tests-et-ci.md) | Que prouvent les tests, la recette e2e et la CI ? | Reproductibilité | Hugo |
| 11 | [11-soutenance.md](11-soutenance.md) | Déroulé de la démo, questions probables du jury et réponses | toutes | Hugo et Adrien |

## Lire avec la pile lancée

Chaque fichier se termine par une section **« À essayer »** : des commandes pour voir de ses
propres yeux ce qui est décrit. Lancer la pile une fois :

```sh
docker compose up -d --build        # planifié : un passage du pipeline toutes les 2 min
# ou, pour une démo pas à pas sans planification :
BIKESHARE_SCHEDULES=off docker compose up -d --build --wait
```

| Interface | Adresse |
|---|---|
| API (Swagger) | <http://localhost:8000/docs> |
| Grafana | <http://localhost:3000> |
| Prefect | <http://localhost:4200> |
| MLflow | <http://localhost:5050> |
| Locust | <http://localhost:8089> |

## Carte du code

```text
main.py                 enchaîne les 4 fonctions mères (sans Prefect)
atelier.py              commandes : verifier, download, replay, inject-bad-batch, pipeline, trigger, serve
qualify.py              qualifier une version du registre
select_model.py         sélectionner une version ou revenir en arrière
predict.py              prédire un CSV avec une version du registre
src/
  config.py             lecture de configs/pipeline.yaml et des variables d'environnement
  acquisition.py        téléchargement vérifié, corpus gelé, rejeu mensuel, lot corrompu
  data_validation.py    contrat Great Expectations + règles métier
  ingestion.py          load_data : valider, mettre en quarantaine ou intégrer, ouvrir le run MLflow
  preprocessing.py      preprocess_data : features, retrait du corpus, split temporel
  training.py           train_models : modèle + baseline « profil horaire »
  evaluation.py         evaluate_models : métriques, corpus gelé, publication du modèle et des preuves
  tracking.py           tout ce qui écrit dans MLflow (Tracker)
  qualification.py      decide() : la politique, fonction pure
  registry.py           qualification, sélection, alias, retour arrière dans le registre MLflow
  flows.py              flows et déploiements Prefect
  db.py                 tables PostgreSQL des traces
  alerts.py             alertes : journal, table, webhook
api/
  main.py               application FastAPI, chargement du champion, traces
  schemas.py            contrat d'entrée et de sortie (Pydantic)
configs/pipeline.yaml   configuration du pipeline
policies/               politique de qualification versionnée
docker/                 init PostgreSQL, provisioning et dashboard Grafana
loadtest/               scénario Locust et campagne de mesure
scripts/e2e.sh          recette de bout en bout
tests/                  46 tests unitaires et d'intégration (sans Docker)
```
