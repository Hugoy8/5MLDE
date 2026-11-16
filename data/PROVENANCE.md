# Provenance et conditions d'utilisation des données

## Source

- **Jeu de données** : Bike Sharing Dataset, UCI Machine Learning Repository (id 275).
- **Page** : <https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset>
- **DOI** : [10.24432/C5W894](https://doi.org/10.24432/C5W894)
- **Producteur** : Hadi Fanaee-T, LIAAD, Université de Porto, à partir des
  historiques publics de Capital Bikeshare (Washington D.C.) et des relevés
  météo de freemeteo.com.
- **Période** : 1er janvier 2011 au 31 décembre 2012, agrégation horaire
  (`hour.csv`, 17 379 lignes).

## Licence et citation

Le jeu est publié par l'UCI sous licence **Creative Commons Attribution 4.0
(CC BY 4.0)** : réutilisation et redistribution autorisées avec attribution.
Le `Readme.txt` de l'archive impose de citer :

> Fanaee-T, Hadi, and Gama, Joao, "Event labeling combining ensemble detectors
> and background knowledge", *Progress in Artificial Intelligence* (2013),
> pp. 1-15, Springer Berlin Heidelberg, doi:10.1007/s13748-013-0040-3.

## Récupération

Les données ne sont pas versionnées dans le dépôt. `python atelier.py download` :

1. télécharge l'archive officielle depuis l'URL de `configs/pipeline.yaml` ;
2. vérifie son SHA-256, puis celui de `hour.csv`, contre `manifest.json` ;
3. extrait `hour.csv` dans `data/raw/` ;
4. construit `data/qualification/corpus.csv` et vérifie son empreinte.

Une archive modifiée par la source arrête la commande : rien n'est entraîné sur
un fichier dont l'empreinte diffère de celle validée le 16 novembre 2026.

## Utilisation dans le projet

| Sous-ensemble | Mois | Rôle |
|---|---|---|
| Lots rejoués | 2011-01 → 2012-10 (22 mois) | Simulent l'arrivée mensuelle de nouvelles données |
| Corpus de qualification | 2012-11, 2012-12 (1 460 h) | Gelé, empreinté, jamais appris : compare toutes les versions |

**Rejeu.** `python atelier.py replay` (ou le flow planifié `bike-replay`) dépose le mois
suivant dans `data/landing/`, sous forme de copie exacte des lignes d'origine.
Le jeu est historique : la simulation reproduit un flux, pas une collecte réelle.

**Variables.** `cnt` est la cible. `casual` et `registered` en sont la
décomposition (`cnt = casual + registered`) : elles sont contrôlées mais jamais
utilisées comme features. `temp`, `atemp`, `hum` et `windspeed` sont normalisées
par la source (divisées par 41, 50, 100 et 67).

## Limites connues

- Deux années seulement : `yr` ne prend que les valeurs 0 et 1, un modèle ne
  peut pas extrapoler à 2013.
- La météo est horaire et observée : en production, il faudrait des prévisions,
  moins précises que les observations utilisées ici.
- Les événements exceptionnels (ouragan Sandy, 29-30 octobre 2012) restent
  dans les données sans traitement particulier.
