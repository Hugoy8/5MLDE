# 4. Qualification, sélection et retour arrière

Fichiers : `policies/qualification-v1.json`, `src/qualification.py`, `src/registry.py`,
`qualify.py`, `select_model.py`.

Trois questions distinctes, trois mécanismes distincts :

| Question | Mécanisme | Résultat |
|---|---|---|
| Cette version est-elle **publiable** ? | **qualification** : politique appliquée aux preuves | tag `production-ready`, `rejected` ou `pending` |
| Doit-elle **remplacer** le champion ? | **sélection** : comparaison au champion en place | alias `champion` déplacé ou non |
| Et si elle **régresse** en production ? | **retour arrière** | alias `champion` remis sur `previous-champion` |

## Cycle de vie d'une version

```mermaid
stateDiagram-v2
    [*] --> pending : evaluate_models publie la version
    pending --> production_ready : politique satisfaite
    pending --> rejected : seuil, gain, segment ou rechargement KO
    pending --> pending : preuve manquante, métrique infinie, corpus incompatible
    production_ready --> champion : sélection (gain ≥ 1 % ou aucun champion)
    production_ready --> production_ready : sélection refusée (gain insuffisant)
    champion --> previous_champion : une autre version est sélectionnée
    previous_champion --> champion : retour arrière
```

## La politique (`policies/qualification-v1.json`)

Un fichier **versionné avec le code**, pas des seuils codés en dur :

| Champ | Valeur | Sens |
|---|---|---|
| `primary_metric` | `mae` | métrique principale, à minimiser |
| `thresholds.mae` | 65 | MAE maximale sur le corpus (≈ 1/3 de la demande moyenne de 190/h) |
| `thresholds.r2` | 0.70 | part de variance expliquée minimale |
| `baseline.min_gain_pct` | 20 | battre la baseline d'au moins 20 % |
| `segments` | `mae_par_meteo`, dégradation max 0 %, support min 90 h | aucune météo fréquente moins bien prédite que par la baseline |
| `admitted_corpus` | empreinte SHA-256 | seul ce corpus est admis pour comparer |
| `reload_tolerance` | 1e-6 | écart maximal entre modèle rechargé et modèle évalué |
| `champion_replacement.min_improvement_pct` | 1.0 | gain minimal sur la MAE du champion pour le remplacer |

Les seuils viennent de l'exploration (`exploration.ipynb`, section 7) : avec 2011 seul, aucun
modèle n'atteint 65 ; dès le début de 2012, le seuil est franchi et le gain dépasse 20 %.

## La décision : `decide(evidence, policy)`

C'est une **fonction pure** : elle reçoit les preuves (un dictionnaire) et la politique, et rend
un verdict motivé. Elle ne touche ni MLflow ni le disque : on la teste sans infrastructure
(10 tests dans `tests/test_qualification.py`).

Les contrôles s'enchaînent dans cet ordre :

| # | Contrôle | Si échec |
|---|---|---|
| 1 | **provenance** : origine connue, pas de données synthétiques | `demo-only` (si synthétique) |
| 2 | **métriques finies** : `mae`, `rmse`, `r2` présentes et non infinies | `pending` |
| 3 | **corpus compatible** : empreinte = celle admise par la politique | `pending` |
| 4 | **rechargement** : modèle rechargé depuis le registre, écart ≤ 1e-6 | `rejected` |
| 5 | **seuils** : MAE ≤ 65, R² ≥ 0,70 | `rejected` |
| 6 | **gain sur la baseline** ≥ 20 % | `rejected` |
| 7 | **segments météo** (≥ 90 h) pas pires que la baseline | `rejected` |
| — | tous les contrôles OK | `production-ready` |

**`pending` n'est pas `rejected`** : `pending` veut dire « impossible de juger » (preuve absente,
protocole différent). **Une preuve manquante ne vaut jamais acceptation.**

## La qualification (`registry.qualify_version`)

1. retrouve le run qui a produit la version et télécharge `evidence/evidence.json` ;
2. **recharge la version depuis le registre** (`models:/bike-demand/N`), prédit les 200 premières
   heures du corpus et compare aux 200 prédictions de référence enregistrées à l'évaluation ;
   le résultat est journalisé (`evidence/reload_check.json`, tag `reload=ok`) ;
3. applique `decide()` ;
4. écrit un **rapport distinct à chaque évaluation** (`reports/qualification-vN-<horodatage>.json`,
   jamais écrasé) avec l'empreinte de la politique ;
5. pose les **tags de version** : `qualification`, `qualification.policy`
   (`bike-qualification@1.0.0`), `qualification.date`, `qualification.reason`,
   `qualification.report`.

Pourquoi recharger ? Pour prouver que **le modèle servi sera exactement celui évalué** (pas de
problème de sérialisation, de version de bibliothèque, de mauvaise version chargée).

## La sélection (`registry.select_version`)

Une version devient `champion` seulement si **toutes** ces conditions tiennent :

| Refus si… | Message |
|---|---|
| elle est déjà champion | « déjà champion » |
| son tag `qualification` n'est pas `production-ready` | « n'est pas qualifiée » |
| elle a été qualifiée avec une autre politique | « preuve produite avec la politique … » |
| la décision **recalculée depuis les preuves** n'est pas `production-ready` | motifs de la politique |
| sa MAE n'améliore pas celle du champion d'au moins 1 % | « n'améliore le champion que de x % » |

Point clé : **un tag posé à la main dans l'interface MLflow ne suffit pas**. La sélection
recalcule la décision à partir des preuves (testé dans `tests/test_flow.py`).

Si tout est bon :

1. l'ancien champion reçoit l'alias **`previous-champion`** ;
2. la version reçoit l'alias **`champion`** et le tag `alias.selected_at` ;
3. l'événement (de, vers, acteur, motif, comparaison) est écrit dans la table `model_events`.

Pourquoi des alias plutôt que les stages Production/Staging ? Les stages sont **dépréciés**
depuis MLflow 2.9. Les alias sont la manière actuelle de désigner « la version servie ».

## Le retour arrière (`select_model.py --rollback`)

```sh
docker compose exec pipeline python select_model.py --rollback --actor hugo --reason "régression constatée"
```

- cible par défaut : la version portée par `previous-champion` (ou `--version N`) ;
- la version cible **doit être qualifiée** (on ne revient pas vers une version non publiable) ;
- en revanche, **aucun gain n'est exigé** : sinon il serait impossible d'annuler une promotion ;
- l'alias `previous-champion` passe sur la version qu'on quitte : un second `--rollback` revient
  donc à la version d'avant (bascule) ;
- l'API suit l'alias et sert la version restaurée **en moins de 15 s, sans redémarrage**.

## Exemple chiffré : la recette du 16/11

| Version | Données jusqu'au | MAE corpus | MAE baseline | Gain baseline | Qualification | Sélection |
|---|---|---:|---:|---:|---|---|
| v1 | 2012-02-29 | 59,7 | 81,6 | 26,8 % | `production-ready` | champion (aucun en place) |
| v2 | 2012-04-30 | 37,2 | 78,4 | 52,6 % | `production-ready` | champion : (59,7 − 37,2) / 59,7 = **+37,7 %** |
| v3 | 2012-05-31 | 41,2 | 75,8 | 45,6 % | `production-ready` | **refusée** : (37,2 − 41,2) / 37,2 = −10,8 % |

Puis `--rollback` : champion v2 → v1, `previous-champion` = v2.

v3 montre l'intérêt de séparer qualification et sélection : elle est **publiable** mais **moins
bonne que le champion**. Une version plus récente n'est pas forcément meilleure.

## À essayer

```sh
docker compose exec pipeline python qualify.py --version 3
docker compose exec pipeline python select_model.py --version 3 --actor moi --reason test --dry-run
docker compose exec pipeline python select_model.py --rollback --actor moi --reason "démo"
curl -s localhost:8000/model                # la version servie change en moins de 15 s
```
