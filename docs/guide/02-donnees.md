# 2. Données : provenance, rejeu et contrôles qualité

Fichiers : `src/acquisition.py`, `src/data_validation.py`, `src/ingestion.py`, `data/manifest.json`.

## Le jeu de données

- **UCI Bike Sharing Dataset** (id 275), système Capital Bikeshare de Washington D.C., 2011-2012.
- `hour.csv` : **17 379 lignes**, une par heure. Il manque 165 heures sur deux ans (pannes du
  système de comptage), donc un mois compte un peu moins de `24 × jours` lignes.
- Licence **CC BY 4.0** : réutilisation libre avec attribution ; la citation imposée par le
  `Readme.txt` de l'archive est reprise dans [PROVENANCE.md](../../data/PROVENANCE.md).
- Rien n'est versionné dans Git : les données sont **téléchargées puis vérifiées**.

| Colonnes | Rôle |
|---|---|
| `instant`, `dteday` | identifiant et date : servent au découpage et à l'audit, **jamais features** |
| `season`, `yr`, `mnth`, `hr`, `holiday`, `weekday`, `workingday` | calendrier : features |
| `weathersit`, `temp`, `atemp`, `hum`, `windspeed` | météo, normalisée entre 0 et 1 : features |
| `casual`, `registered` | locations occasionnelles et abonnées : **contrôlées mais jamais features** |
| `cnt` | **cible** : `cnt = casual + registered` |

**Piège principal : la fuite de cible.** `casual + registered` donne exactement `cnt`. Les
donner au modèle reviendrait à lui souffler la réponse, et ces valeurs sont inconnues au moment
de prédire. On les garde seulement pour vérifier la cohérence des lots.

Détail de chaque colonne : [DICTIONNAIRE.md](../../data/DICTIONNAIRE.md).

## Acquisition vérifiée (`acquisition.download`)

```mermaid
flowchart LR
    U["URL UCI<br/>(configs/pipeline.yaml)"] --> Z["archive .zip"]
    Z -->|SHA-256 = manifest ?| H["hour.csv"]
    H -->|SHA-256 = manifest ?| R["data/raw/hour.csv"]
    H --> C["lignes de 2012-11 et 2012-12"]
    C -->|SHA-256 = manifest ?| Q["data/qualification/corpus.csv"]
```

1. télécharge l'archive (une seule fois, elle est ensuite relue depuis le disque) ;
2. vérifie son empreinte, puis celle de `hour.csv`, puis celle du corpus de qualification,
   contre `data/manifest.json` ;
3. **toute différence arrête tout** (`DataIntegrityError`) : rien n'est entraîné sur un fichier
   qui n'est pas celui validé le 16 novembre 2026.

**Pourquoi copier les lignes « octet pour octet »** plutôt que relire avec pandas et réécrire ?
Parce qu'une réécriture changerait le format des nombres selon la version de pandas, donc les
empreintes. Les fichiers dérivés (corpus, lots) sont des **sous-ensembles exacts** des lignes
d'origine : leurs empreintes sont stables partout (local, Docker, CI).

## L'arborescence `data/`

| Dossier | Contenu | Qui écrit |
|---|---|---|
| `raw/` | archive UCI et `hour.csv` d'origine | `download` |
| `qualification/corpus.csv` | 1 460 heures de nov.-déc. 2012, gelées | `download` |
| `landing/` | lots en attente de traitement | `replay`, `inject-bad-batch` |
| `processed/` | lots intégrés avec succès (archivés) | ingestion |
| `rejected/` | lots refusés + rapport JSON de chacun | ingestion (quarantaine) |
| `curated/hour.csv` | **snapshot** : toutes les heures validées, triées | ingestion |
| `diagnostics/` | rapports de validation de chaque passage (succès et rejets) | ingestion |

Dans Docker, `data/` est le volume `bikeshare_data` monté sur `/data`.

## Le rejeu : simuler l'arrivée des données

Le jeu est historique ; le sujet autorise à le **rejouer par lots à condition de le dire**.

- `acquisition.replay(config, count)` dépose les `count` mois suivants dans `landing/`, sous la
  forme `hour-AAAA-MM.csv` (copie exacte des lignes du mois) ;
- un mois déjà livré (présent dans `landing/`, `processed/` ou `rejected/`) n'est jamais relivré ;
- **les mois de qualification (2012-11, 2012-12) ne sont jamais rejoués** ;
- au premier démarrage : **14 mois** d'un coup (`bootstrap_months`, 2011-01 → 2012-02), pour
  avoir assez d'historique ; ensuite **un mois toutes les 10 minutes** (flow `bike-replay`),
  jusqu'à 2012-10 (22 mois au total).

| Mois | Rôle |
|---|---|
| 2011-01 → 2012-02 (14) | historique initial |
| 2012-03 → 2012-10 (8) | rejeu mensuel |
| 2012-11 → 2012-12 (2) | corpus de qualification gelé, jamais appris |

## Les contrôles qualité (`data_validation.validate_frame`)

Chaque lot passe **avant tout prétraitement** par deux familles de contrôles.

### Contrat Great Expectations (37 expectations par lot)

| Expectation | Détail |
|---|---|
| colonnes exactes | les 17 colonnes, ni plus ni moins |
| nombre de lignes | entre 1 et 744 (= 31 × 24) |
| aucune valeur nulle | sur les 17 colonnes |
| unicité | `instant` unique ; couple (`dteday`, `hr`) unique |
| format de date | `dteday` au format `AAAA-MM-JJ` |
| plages | `season` 1-4, `yr` 0-1, `mnth` 1-12, `hr` 0-23, `weekday` 0-6, `weathersit` 1-4, `temp`, `atemp`, `hum`, `windspeed` entre 0 et 1 |
| indicateurs | `holiday`, `workingday` ∈ {0, 1} |
| comptages | `casual`, `registered`, `cnt` ≥ 0 |

Le contexte GX est **éphémère** (rien à installer ni à configurer sur disque) : la suite est
reconstruite en code à chaque validation.

### Règles métier (5)

Ce qu'une expectation unitaire n'exprime pas : relations entre colonnes et entre lots.

| Règle | Pourquoi |
|---|---|
| `cnt = casual + registered` | la cible doit être la somme de ses composantes |
| `mnth` cohérent avec `dteday` | un mois saisi faux trahit un lot corrompu |
| `yr` cohérent avec `dteday` (0 = 2011, 1 = 2012) | idem pour l'année |
| `workingday` = ni férié ni week-end | règle du jeu, vérifiée sur toutes les lignes |
| heure déjà intégrée | une heure déjà dans le snapshot (ou dans un autre lot du même passage) est refusée |

Le rapport de validation (JSON) liste chaque contrôle en échec, le nombre de lignes concernées
et quelques exemples. Il est écrit **même en cas de rejet** : il sert au diagnostic.

## Le déroulé de `load_data` (ingestion)

```mermaid
flowchart TB
    A[Configuration] --> B{"MLflow joignable ?"}
    B -->|non| X1["TrackingError<br/>(Prefect réessaie 2 fois)"]
    B -->|oui| C{"lots dans landing/ ?"}
    C -->|non| D{"snapshot déjà entraîné ?<br/>(run FINISHED avec la même empreinte)"}
    D -->|oui| UP["UP_TO_DATE : rien à faire"]
    D -->|non| RUN
    C -->|oui| RUN["ouvre le run MLflow"]
    RUN --> V["valide chaque lot"]
    V -->|un lot non conforme| QU["lots fautifs → rejected/ + rapport<br/>run FAILED, ValidationError<br/>les lots conformes restent en attente"]
    V -->|tous conformes| INT["intègre au snapshot<br/>(écriture atomique .tmp → hour.csv)<br/>lots → processed/"]
    INT --> SNAP["revalide le snapshot complet"]
    SNAP --> PROV["empreinte, provenance (Git, Python),<br/>tags, paramètres, artefacts MLflow"]
    PROV --> OUT["IngestedData → prétraitement"]
```

Points importants :

- **MLflow est vérifié avant toute écriture** : si le suivi est en panne, aucun fichier n'est
  déplacé, le lot reste dans `landing/` et sera traité au passage suivant.
- **Le run MLflow est ouvert avant la barrière de validation** : un lot refusé laisse donc un run
  `FAILED` avec le motif (tag `execution.failed_step`). Le refus est tracé, pas silencieux.
- **Un seul lot fautif bloque tout le passage** ; seuls les fautifs partent en quarantaine, les
  conformes attendent le passage suivant (ils seront intégrés sans le lot fautif).
- **Intégration atomique** : le snapshot est écrit dans un fichier temporaire puis renommé ;
  une panne au milieu ne laisse jamais un snapshot à moitié écrit.
- **Idempotence** : sans nouveau lot, si un run `FINISHED` existe déjà pour l'empreinte exacte du
  snapshot, rien n'est refait. Un passage toutes les 2 minutes ne crée donc pas de run inutile.
  Si un entraînement a échoué après l'intégration (MLflow tombé en cours de route), le snapshot
  n'a pas de run `FINISHED` : il est réentraîné au passage suivant.

## L'incident contrôlé « lot invalide »

`python atelier.py inject-bad-batch` fabrique le **mois suivant** avec deux défauts :

- `hum` multipliée par 100 sur les 24 premières lignes (humidité en pourcentage) ;
- `cnt = -5` sur une ligne (ce qui casse aussi `cnt = casual + registered`).

Le fichier s'appelle `hour-AAAA-MM-corrupt.csv`. Au passage suivant :

```text
ValidationError: Lot(s) non conforme(s) mis en quarantaine : hour-2012-03-corrupt.csv.
Entraînement interrompu. hour-2012-03-corrupt.csv → expect_column_values_to_be_between(hum) x24 ;
expect_column_values_to_be_between(cnt) x1 ; cnt = casual + registered() x1. Rapport : /data/diagnostics/…
```

Le nom suffixé `-corrupt` ne compte pas comme « mois livré » : le vrai mois sera livré
normalement par le rejeu suivant (testé dans `tests/test_data.py`).

## À essayer

```sh
docker compose exec pipeline python atelier.py verifier          # empreintes et versions
docker compose exec pipeline ls /data/landing /data/processed /data/rejected
docker compose exec pipeline python atelier.py inject-bad-batch
docker compose exec pipeline python atelier.py trigger           # échoue : c'est voulu
docker compose exec pipeline sh -c 'cat /data/rejected/*-corrupt-*.json'
```

## Questions fréquentes

- **Pourquoi ne pas corriger automatiquement un lot invalide ?** Parce qu'on ne sait pas quelle
  valeur est la bonne. Corriger la source, ne pas contourner la validation.
- **Pourquoi ne pas réessayer un lot invalide ?** Il échouerait à l'identique. Les reprises ne
  visent que les pannes d'infrastructure (voir [05](05-orchestration-et-alertes.md)).
- **Et la météo 4 (fortes intempéries) ?** Elle existe (3 heures sur deux ans) : elle est admise
  par les contrôles et l'API, mais la prédiction y est peu fiable.
