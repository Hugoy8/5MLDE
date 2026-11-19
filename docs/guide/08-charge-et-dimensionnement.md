# 8. Tests de charge et dimensionnement

Fichiers : `loadtest/locustfile.py`, `loadtest/benchmark.py`, `docs/loadtest/results.csv`.

## Le scénario utilisateur (`locustfile.py`)

Chaque utilisateur virtuel attend **0,5 à 1,5 s** entre deux actions (≈ 1,2 requête/s avec les
retours), et tire au sort :

| Poids | Action | Détail |
|---|---|---|
| 80 % | `/predict` | une heure réelle du corpus de qualification ; **30 %** du temps, suivie d'un `/feedback` avec le vrai `cnt` |
| 10 % | `/predict/batch` | un lot de 24 heures (une journée) |
| 10 % | `/predict` invalide | `hum = 1.7` : un **422 est attendu** et compté comme un succès |

Les entrées viennent de **vraies heures** (corpus), pas d'une requête répétée à l'identique : le
modèle et la base travaillent comme en usage réel, et les retours alimentent la MAE en ligne.

## Le protocole de mesure (`benchmark.py`)

Pour chaque configuration de l'API :

1. **recréer le conteneur `api`** avec `API_WORKERS`, `API_CPUS`, `API_OMP_THREADS` ;
2. attendre `/ready` (un champion chargé) ;
3. appliquer **3 paliers** de 45 s : **50, 150, 300 utilisateurs** (Locust lancé dans le réseau
   Compose, statistiques remises à zéro après la montée en charge) ;
4. relever CPU et mémoire du conteneur toutes les 2 s (`docker stats`), hors premier tiers ;
5. écrire une ligne par palier dans `docs/loadtest/results.csv`.

Configurations comparées (workers, vCPU, threads OpenMP) : `1/1/1`, `2/1/1`, `2/2/1`, `4/4/1`
et `2/2/8` (le réglage OpenMP par défaut : un thread par cœur visible de l'hôte, ici 8).

```sh
uv run --locked python loadtest/benchmark.py           # campagne complète (~17 min), pile démarrée
uv run --locked python loadtest/benchmark.py --quick   # 1 configuration, 1 palier de 20 s
```

## Résultats (Mac Apple Silicon, Docker VM 8 vCPU / 6 Go)

| Workers | vCPU | OpenMP | Utilisateurs | req/s | p50 (ms) | p95 (ms) | p99 (ms) | Échecs | CPU | RAM (Mio) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1 | 50 | 60,6 | 7 | 32 | 74 | 0 % | 31 % | 275 |
| 1 | 1 | 1 | 150 | 155,4 | 110 | 470 | 610 | 0 % | 90 % | 284 |
| 1 | 1 | 1 | 300 | 157,9 | 1 100 | 1 700 | 1 900 | 0 % | 98 % | 305 |
| 2 | 1 | 1 | 150 | 139,9 | 11 | 1 200 | 1 500 | 0 % | 75 % | 469 |
| 2 | 2 | 1 | 150 | **178,6** | **5** | **24** | **70** | 0 % | 67 % | 590 |
| 2 | 2 | 1 | 300 | 206,6 | 540 | 1 700 | 2 000 | 0 % | 195 % | 481 |
| 4 | 4 | 1 | 150 | 184,1 | 5 | 27 | 96 | 0 % | 80 % | 867 |
| 4 | 4 | 1 | 300 | 358,5 | 8 | 170 | 580 | 0 % | 189 % | 888 |
| 2 | 2 | 8 | 150 | 61,4 | 1 900 | 2 600 | 3 100 | 0 % | 205 % | 630 |

(Tableau complet : [SYNTHESE.md](../SYNTHESE.md#4-tests-de-charge-et-dimensionnement).)

## Comment lire ces chiffres

- **Aucune erreur à aucun palier.** En surcharge, les requêtes font la queue : le service ralentit
  mais ne rejette rien. **La latence est donc l'indicateur de saturation**, pas le taux d'erreur.
- **Le débit plafonne quand le CPU sature** : 1 worker / 1 vCPU tient ≈ 155 req/s, puis la
  latence explose (p95 de 470 ms à 1,7 s).
- **Plus de workers que de CPU dégrade tout** : 2 workers sur 1 vCPU se disputent le même cœur
  (p95 1,2 s à 150 utilisateurs, contre 470 ms avec un seul worker).
- **2 workers / 2 vCPU** : 179 req/s avec un p95 de 24 ms ; saturation vers 207 req/s.
- **4 workers / 4 vCPU** : 358 req/s, mais seulement 1,9 cœur utilisé sur 4. La limite n'est plus
  l'API : ce sont les **écritures PostgreSQL** (2 à 3 insertions par prédiction) et le
  **générateur de charge**, qui partagent la même machine virtuelle.

### Le piège OpenMP

`HistGradientBoostingRegressor` prédit avec OpenMP. Par défaut, **chaque worker lance autant de
threads que de cœurs visibles (8)**, même pour prédire une seule ligne. Avec 2 workers sur
2 vCPU, cela fait 16 threads pour 2 cœurs : changements de contexte permanents. Résultat mesuré :
débit maximal de 207 → **61 req/s**, p95 de 24 ms → **2,6 s**. D'où `OMP_NUM_THREADS=1` imposé
dans `docker-compose.yml`.

## La recommandation

Objectif retenu : **p95 < 100 ms, aucune erreur serveur, 30 % de marge** sous la saturation mesurée.

| Charge visée | Configuration | Ressources | Appui mesuré |
|---|---|---|---|
| ≤ 50 req/s | 1 worker | 1 vCPU, 512 Mio | p95 32 ms à 61 req/s ; saturation 155 req/s |
| **≤ 150 req/s (défaut)** | **2 workers** | **2 vCPU, 1 Gio** | **p95 24 ms à 179 req/s ; saturation 207 req/s** |
| ≤ 250 req/s | 4 workers | 4 vCPU, 1,5 Gio | p95 27 ms à 184 req/s, 170 ms à 358 req/s |
| au-delà | plusieurs réplicas derrière un répartiteur, traces découplées (file) | — | la 4e configuration ne sature pas son CPU |

Règles générales : **un worker par vCPU**, **`OMP_NUM_THREADS=1`**, mémoire ≈ **250 Mio par worker**
plus une marge. Le défaut de `docker-compose.yml` (2 workers, 2 vCPU, 1 Gio) applique la ligne
centrale. Pour changer : `API_WORKERS`, `API_CPUS`, `API_MEMORY` dans `.env`.

Ordre de grandeur métier : prévoir les 24 prochaines heures de 500 stations = **un** appel
`/predict/batch` par heure. C'est l'usage **interactif** (application, planification des
rééquilibrages) qui dimensionne le service.

## Limites de la mesure

Générateur, API et PostgreSQL tournent sur la **même VM** : les chiffres **comparent des
configurations entre elles**, ils ne garantissent pas une capacité absolue. Une campagne sur
l'infrastructure cible serait nécessaire avant une vraie mise en production.

## À essayer

```sh
open http://localhost:8089     # Locust : 50 utilisateurs, spawn rate 10, host http://api:8000
open http://localhost:3000     # regarder la latence et le débit bouger en direct
```
