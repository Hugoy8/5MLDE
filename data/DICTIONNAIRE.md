# Données et limites

Source : `hour.csv` de l'archive UCI Bike Sharing (voir [PROVENANCE.md](PROVENANCE.md)), 17 379 heures
du 1er janvier 2011 au 31 décembre 2012. Le manifeste fournit les SHA-256 de l'archive, du fichier
et du corpus de qualification. Les fichiers rejoués sont des copies exactes des lignes d'origine.

| Champ | Usage dans le projet |
|---|---|
| instant | Identifiant de l'heure ; unicité contrôlée, audit du split ; jamais feature |
| dteday | Date `AAAA-MM-JJ` ; découpage des lots mensuels et split temporel ; jamais feature |
| season | Saison astronomique de 1 à 4 : 1 du 21 décembre au 20 mars (le `Readme.txt` UCI la nomme « springer ») ; feature |
| yr | 0 = 2011, 1 = 2012 ; cohérence avec `dteday` contrôlée ; feature |
| mnth | Mois de 1 à 12 ; cohérence avec `dteday` contrôlée ; feature |
| hr | Heure de 0 à 23 ; unique par date ; feature et clé de la baseline |
| holiday | Jour férié (0/1) ; feature |
| weekday | Jour de la semaine, 0 = dimanche ; feature |
| workingday | 1 si ni férié ni week-end, règle vérifiée sur toutes les lignes ; feature et clé de la baseline |
| weathersit | Météo de 1 (dégagé) à 4 (fortes intempéries) ; feature et segments de la politique |
| temp, atemp | Température et ressentie divisées par 41 et 50 ; entre 0 et 1 ; features |
| hum, windspeed | Humidité et vent divisés par 100 et 67 ; entre 0 et 1 ; features |
| casual, registered | Locations des usagers occasionnels et abonnés ; contrôlées, **jamais features** (fuite) |
| cnt | Cible : locations sur l'heure, `cnt = casual + registered` vérifié pour chaque lot |

Il manque 165 heures sur deux ans (pannes du comptage) : un lot mensuel compte entre 1 et
744 lignes, sans nombre exact imposé. Seules 3 heures sont en météo 4 : la valeur est admise mais
la prédiction y est peu fiable, et ce segment est trop rare pour la politique (seuil de 90 heures).

Novembre et décembre 2012 (1 460 heures) forment le corpus de qualification gelé : jamais rejouées,
retirées du prétraitement par sécurité, utilisées pour comparer toutes les versions. Ce corpus sert
à sélectionner ; ce n'est plus un test final indépendant.

Les variables météo sont des observations : à l'inférence réelle, il faudrait des prévisions. La
croissance de 2011 à 2012 (+65 %) n'est apprise qu'à travers `yr`, qui ne permet pas d'extrapoler à
une troisième année. Les résultats sont une évaluation rétrospective sur un historique rejoué.
