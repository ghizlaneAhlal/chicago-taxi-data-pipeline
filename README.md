# Chicago Taxi — pipeline data local

Projet réalisé par Ghizlane Ahlal dans le cadre du test technique Data Engineer d'Artefact.

Pipeline de démonstration pour le [jeu de données Taxi Trips 2013–2023 de Chicago](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew). Il télécharge une période bornée, conserve les réponses CSV, les transforme avec PySpark et expose trois tables Parquet interrogeables en SQL.

## Points clés

- Pipeline local de bout en bout : ingestion, transformation, contrôle qualité et exposition BI.
- Orchestration par Airflow et traitement distribué avec PySpark, exécuté en mode local pour cette démonstration.
- Architecture médaillon Bronze / Silver / Gold sur stockage objet MinIO.
- Dashboard Streamlit pour consulter les KPI et la qualité des données.
- Exécution reproductible avec Docker Compose et tests automatisés.

## Démarrage rapide

### 1. Prérequis

- Docker Engine et Docker Compose v2 installés et démarrés.
- Une connexion Internet pour les images, les dépendances et les données de Chicago.
- Environ 6 Go de mémoire disponibles pour Docker et suffisamment d'espace disque.
- Les ports locaux `8080`, `8501`, `9000` et `9001` libres.

### 2. Démarrer les services

Depuis le répertoire du projet, lancer cette commande pour tester **une journée de données** :

```bash
START_DATE=2023-01-01 END_DATE=2023-01-02 docker compose up --build -d
```

La date de début est incluse et la date de fin exclue. Le premier démarrage peut prendre plusieurs minutes, car Docker télécharge les images et leurs dépendances. Sans variables, la période par défaut est le mois de janvier 2023 entier.

Pour suivre l'initialisation d'Airflow, lancer `docker compose logs -f airflow`. Utiliser `Ctrl+C` pour quitter les journaux sans arrêter les services.

### 3. Déclencher le pipeline

1. Ouvrir Airflow sur http://localhost:8080 après son initialisation.
2. Se connecter avec l'utilisateur `admin` et le mot de passe généré localement :

   ```bash
   docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
   ```

3. Activer le DAG `chicago_taxi_pipeline` et le déclencher avec le bouton ▶.
4. Attendre que ses quatre tâches soient vertes. En cas d'échec, cliquer sur la tâche concernée pour consulter ses journaux.

Le démarrage des services ne déclenche pas automatiquement le DAG. Une journée de données permet un premier essai plus rapide qu'un mois complet.

### 4. Explorer les résultats

| Interface | Adresse | Utilisation |
|---|---|---|
| Airflow | http://localhost:8080 | Déclencher le DAG et consulter les journaux |
| Tableau de bord | http://localhost:8501 | Explorer les indicateurs et la qualité des données |
| MinIO | http://localhost:9001 | Parcourir les fichiers du bucket `taxi-lake` |

Pour la console MinIO, utiliser `minioadmin` comme identifiant et mot de passe. Ces identifiants sont destinés uniquement à la démonstration locale. Le bucket est créé lors de la première ingestion et le tableau de bord affiche les résultats après un DAG réussi.

Pour arrêter les services sans effacer les volumes et leurs données :

```bash
docker compose down
```

La suppression des volumes Docker efface les données qu'ils contiennent.

## Architecture

```text
Chicago SODA API -- CSV paginés --> MinIO bronze + métadonnées
                                       |
Airflow DAG                            v
  ingestion -> silver -> gold -> qualité
                 |          |
                 v          v
          MinIO silver   MinIO gold --> Spark SQL / Streamlit
          + quarantaine
```

Airflow et Spark local partagent un conteneur ; MinIO représente le stockage objet. Les données restent dans des volumes Docker. Aucun cluster Spark séparé n'est nécessaire pour ce volume.

L'image MinIO provient du miroir communautaire `mttjsc/minio` : l'image officielle `minio/minio` n'est plus disponible sur Docker Hub. Pour un environnement de production, utiliser une image vérifiée et maintenue selon la politique de sécurité de l'organisation.

## Tableau de bord

Ouvrir http://localhost:8501 après un DAG réussi. L'onglet **Vue BI** présente les revenus, trajets, durées et zones ; **Qualité des données** présente les lignes rejetées et leurs motifs. Le bouton d'actualisation recharge les données. La vue utilise les tables Gold et la quarantaine de la dernière exécution : les zones couvrent toute la période disponible. Le total qualité additionne les trajets valides dédupliqués et les rejets ; les doublons valides supprimés ne sont pas comptés. Si le pipeline est en cours de réécriture, attendre sa fin avant de consulter les résultats.

## Source et reproduction

La période par défaut est **du 1er janvier 2023 inclus au 1er février 2023 exclu**. L'ingestion utilise l'API SODA CSV avec filtre sur `trip_start_timestamp`, tri par date et identifiant, et pagination par `$limit`/`$offset` de 50 000 lignes. Elle sélectionne les neuf colonnes utiles ; chaque réponse CSV est conservée telle que reçue. Les métadonnées séparées enregistrent source, période, date d'ingestion et empreinte SHA-256 des pages.

Pour passer de l'essai d'une journée au mois complet, recréer les services avec les dates souhaitées, puis déclencher à nouveau le DAG :

```bash
START_DATE=2023-01-01 END_DATE=2023-02-01 docker compose up -d --force-recreate
```

Pour changer la période, recréer le service avec les variables souhaitées, puis déclencher à nouveau le DAG. `PAGE_SIZE` peut être adapté ; `SOCRATA_APP_TOKEN` est facultatif et peut réduire les limitations de débit. `MAX_REJECTION_RATE` définit la proportion maximale de lignes rejetées, entre `0` et `1` ; sa valeur par défaut est `0.05` (5 %). Par exemple, ajouter `MAX_REJECTION_RATE=0.10` à la commande Compose autorise jusqu'à 10 % de rejets. Une requête vide ou une erreur HTTP fait échouer l'ingestion. Les données du portail peuvent changer : le tri assure une pagination stable uniquement si la source ne change pas pendant le téléchargement.

## Données et règles

- **Bronze** : `bronze/chicago_taxi/start=..._end=.../page-*.csv`, une partition par fenêtre demandée ; métadonnées dans `metadata/`.
- **Silver** : schéma CSV explicite en chaînes, puis conversion des dates, montants et métriques. Les identifiants absents, dates invalides, durées, tarifs ou totaux invalides et valeurs négatives sont rejetés avec un motif dans `quarantine/chicago_taxi`. Les doublons valides sont départagés de manière déterministe par empreinte de leur contenu. Parquet est partitionné par `trip_date` ; les dates source sont interprétées en heure de Chicago.
- **Gold** : `daily_revenue` (somme de `trip_total` et nombre de trajets), `average_trip_duration` (secondes), `pickup_zones` (nombre et revenu par secteur communautaire de prise en charge). Les secteurs inconnus sont exclus de ce dernier tableau. Le contrôle final vérifie que Silver n'est pas vide et que le nombre de trajets correspond au total Gold.

Avant d'écrire Silver et de lancer Gold, le pipeline compte indépendamment les lignes source, valides dédupliquées, rejetées et les doublons valides supprimés. Il vérifie `source = valides + rejetées + doublons`, exige au moins un trajet valide et échoue si la proportion de rejets dépasse le seuil configuré. Le taux utilise toutes les lignes source comme dénominateur ; le seuil est inclusif.

Un rapport JSON est enregistré dans `quality/runs/<run_id>.json` et `quality/latest.json`, même si cette validation échoue. L'onglet qualité affiche sa période, son identifiant d'exécution, ses comptes et son résultat. Ce rapport valide les données avant écriture : il ne confirme pas que les tâches ultérieures ont réussi. Si une exécution échoue, les données et motifs de rejet déjà affichés peuvent provenir d'une exécution précédente.

Le DAG autorise une seule exécution à la fois et réécrit les sorties Silver et Gold pour la fenêtre configurée : une nouvelle fenêtre **remplace** les tables précédentes. Une reprise complète du DAG réingère la fenêtre ; une source modifiée peut donc modifier les résultats. Les écritures ne sont pas transactionnelles : en cas d'échec, relancer le DAG avant de consulter Gold. Il s'agit d'un exemple local, pas d'un stockage de production.

## Exemple vérifié

Lors d'une exécution locale sur janvier 2023, neuf pages CSV ont fourni 414 478 lignes source. Le traitement a produit **413 988 trajets valides**, **490 lignes rejetées** et **10 433 294,65 $** de revenu total (`trip_total`). Ces valeurs sont un exemple : le jeu de données public peut évoluer.

## Consulter les résultats en SQL

Après succès du DAG :

```bash
docker compose exec -w /opt/airflow/project airflow python -m src.query "SELECT * FROM daily_revenue ORDER BY trip_date LIMIT 10"
docker compose exec -w /opt/airflow/project airflow python -m src.query "SELECT * FROM pickup_zones ORDER BY trip_count DESC LIMIT 10"
```

Les vues disponibles sont `daily_revenue`, `average_trip_duration` et `pickup_zones`. Spark SQL fournit ici une interface de requête ponctuelle, pas un serveur BI persistant.

## Tests

Les tests couvrent la pagination, le résultat vide, les rejets, les doublons et les agrégats sur des données synthétiques. Dans l'image construite :

```bash
docker compose run --rm -v "$PWD/tests:/opt/airflow/project/tests:ro" -v "$PWD/dashboard:/opt/airflow/project/dashboard:ro" -w /opt/airflow/project airflow python -m unittest discover -s tests -v
```

Le test d'intégration du tableau de bord vérifie le chargement des deux onglets. Il nécessite MinIO démarré et les données produites par un DAG réussi :

```bash
docker compose exec -w /app/dashboard dashboard python -m unittest test_app -v
```

## Arbitrages et perspectives

Dans le temps imparti, j'ai privilégié une solution simple, reproductible et exécutable localement avec Docker Compose.

SQLite et l'exécuteur séquentiel d'Airflow simplifient le lancement local. Les identifiants MinIO sont uniquement destinés à cette démonstration.

Avec plus de temps, j'aimerais explorer un déploiement sur **Google Cloud Platform** : utiliser **Cloud Storage** pour le datalake, **Dataproc** pour les traitements PySpark et **BigQuery** pour exposer les données analytiques aux équipes BI. Cela permettrait également d'étudier les enjeux de passage à l'échelle, de sécurité et de supervision.
