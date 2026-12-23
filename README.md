<p align="center"><img src="docs/logo/sahlpay_logo.png" width="140" alt="Logo SahlPay"></p>

# SahlPay : plateforme Big Data pour un portefeuille mobile

Projet Écosystème Big Data 2, EMSI, 5e année, 2026/2027. Binôme : Mustapha, [binôme].

Suivi des paiements en temps réel et détection de structures inhabituelles avec Apache Spark, Kafka, GraphX et
GraphFrames. SahlPay.ma est une entreprise fictive ; toutes les données sont générées.

> Statut : **jalon 2 terminé**. Jalon 1 : Parties 1 à 3 (batch). Jalon 2 : Parties 4 et 5 (streaming Kafka,
> Bronze/Silver/Gold, Delta Lake, reprise après arrêt) et Partie 6 (GraphFrames en PySpark, GraphX en Scala).

## Architecture

```text
producer.py ──> Kafka (topic transactions, 3 partitions) ──> Spark Structured Streaming ──> MinIO
                                                              (Parties 4-5)                  lake/bronze -> silver -> gold

Jalon 2 (streaming, Parties 4-5) :
Kafka ──> bronze/transactions_raw (JSON brut) ──> silver/transactions_clean (dédoublonné, enrichi, city/date)
      ──> gold/kpi_city_10min (Delta, tumbling 10 min, MERGE) ──> gold/device_sessions (session_window)
      ──> taux de rejet (sliding 10 min / 5 min)              checkpoints/<requête>/ (offsets, commits, state)

Jalon 2 (graphes, Partie 6) :
silver ──> sommets/arêtes (GraphFrames, PySpark) ──> silver/graph (Parquet, VertexId Long) ──> GraphX (Scala)
       ──> motifs, degrés, seuils ──> gold/graph_analysis (partitionné par anomaly_type), gold/graph_metrics

Jalon 1 (batch) :
producer.py --mode file ──> transactions_history.jsonl ──> MinIO lake/bronze/history/
                                                              │
                         Jupyter (Driver) ──> Spark Master ──> Worker 1 / Worker 2 (Executors)
                                                              │
                                                  MinIO lake/silver/transactions_history/ (Parquet par ville)
```

| Service | Rôle | Adresse |
| --- | --- | --- |
| `spark-master` | Cluster manager standalone : enregistre les Workers et attribue les ressources | <http://localhost:8080> |
| `spark-worker-1`, `spark-worker-2` | Machines de calcul ; chacune lance un Executor (2 cœurs, 2 Go par défaut) | <http://localhost:8081>, <http://localhost:8082> |
| `jupyter` | Notebooks PySpark ; c'est ici que tourne le **Driver** | <http://localhost:8888> (Spark UI de l'application : <http://localhost:4040>) |
| `minio` | Stockage objet compatible S3, bucket `lake` | API <http://localhost:9000>, console <http://localhost:9001> |
| `kafka` | Bus de messages en mode KRaft (sans ZooKeeper) | `kafka:9092` dans Docker, `localhost:29092` depuis la machine |
| `kafka-init`, `mc` | Conteneurs ponctuels : créent le topic `transactions` et le bucket `lake`, puis s'arrêtent | |
| `api` | Passerelle de l'application mobile : reçoit les paiements du téléphone et les publie dans Kafka ; sert aussi l'application web (iPhone) | <http://localhost:8000> |

## Versions

| Composant | Version |
| --- | --- |
| Apache Spark | 3.5.3 (Scala 2.12, Java 11, image `apache/spark`) |
| Hadoop AWS (S3A) | 3.3.4 + AWS SDK bundle 1.12.262 |
| Connecteur Kafka pour Spark | spark-sql-kafka-0-10_2.12 3.5.3 |
| Delta Lake | delta-spark_2.12 3.2.0 (+ delta-storage 3.2.0) |
| GraphFrames | graphframes 0.8.3-spark3.5-s_2.12 (jar dans `/opt/spark/jars`, module Python dans le `PYTHONPATH`) |
| GraphX | fourni avec Spark 3.5.3 (Scala 2.12), lancé avec `spark-shell -i` |
| Apache Kafka | 3.8.0, mode KRaft |
| MinIO | RELEASE.2024-10-13T13-34-11Z |

Le Master, les Workers et Jupyter utilisent **la même image** : le Driver et les Executors ont ainsi la même
version de Python, condition imposée par PySpark.

## Structure du dépôt

```text
docker-compose.yml          services du cluster
docker/spark/Dockerfile     image Spark + Jupyter + jars S3A, Kafka, Delta
.env.example                identifiants MinIO et ressources des Workers (copier en .env)
producer/producer.py        générateur de transactions (version de secours, voir plus bas)
data/merchants.json         référentiel des 300 commerçants
notebooks/
  sahlpay_spark.py          configuration commune de la SparkSession (Master, MinIO)
  partie1_cluster.ipynb
  partie2_rdd.ipynb
  partie3_sql_dataframes.ipynb
  sahlpay_streaming.py      jalon 2 : lecture Kafka, schéma, chemins du lac, producteur, lecture des checkpoints
  sahlpay_pipeline.py       jalon 2 : requêtes Bronze, Silver, Gold (tumbling/Delta, sliding, session)
  partie4_streaming.ipynb
  partie5_pipeline.ipynb
  partie6_graphframes.ipynb
streaming/run_pipeline.py   pipeline des Parties 4-5 en continu (arrière-plan)
graphx/GraphXAnalysis.scala analyse GraphX en Scala (degrees, connectedComponents, pageRank)
graphx/run_graphx.sh        lancement de spark-shell avec la configuration du cluster et de MinIO
outputs/                    résultats écrits par les notebooks (CSV, lineage, plans explain)
api/server.py               API de l'application mobile -> Kafka (port 8000)
mobile/                     application Android SahlPay Wallet (voir mobile/README.md)
.github/workflows/          compilation automatique de l'APK
docs/captures/              captures d'écran pour le rapport
```

## Prérequis

- Docker Desktop (ou Docker Engine + Compose v2), avec **au moins 6 Go de mémoire** alloués à Docker.
- Ports libres : 4040, 7077, 8080 à 8082, 8888, 9000, 9001, 29092.
- Connexion Internet au premier lancement (téléchargement des images et des jars, 10 à 15 minutes).

## Lancement pas à pas

```bash
# 1. Configuration
cp .env.example .env

# 2. Construire l'image et démarrer le cluster
docker compose up -d --build
docker compose ps                    # kafka, minio, spark-master, 2 workers, jupyter : "running"
                                     # kafka-init et mc : "exited (0)", c'est normal

# 3. Générer l'historique de 50 000 transactions (dans le conteneur, rien à installer sur la machine)
docker compose exec jupyter python producer/producer.py --mode file --n 50000 \
    --merchants data/merchants.json --out data/transactions_history.jsonl

# 4. Copier les fichiers dans le lac MinIO (bronze/history et reference)
docker compose run --rm mc
```

Ensuite, ouvrir <http://localhost:8888> et exécuter dans l'ordre :

1. `notebooks/partie1_cluster.ipynb`
2. `notebooks/partie2_rdd.ipynb`
3. `notebooks/partie3_sql_dataframes.ipynb`

La Partie 3 relit les résultats de la Partie 2 (fichiers dans `outputs/`) pour comparer les temps : exécuter
les notebooks dans cet ordre.

### Utiliser les fichiers fournis par l'enseignant

`producer/producer.py` est une version de secours qui respecte le format du cahier des charges (section 2.1) :
cycle de vie des transactions, environ 5 % d'événements en retard, environ 2 % de doublons, appareil partagé,
transferts circulaires et comptes collecteurs. Si vous avez le `producer.py` et le `merchants.json` officiels :

1. remplacez `producer/producer.py` et `data/merchants.json` par les fichiers officiels ;
2. vérifiez les noms des champs de `merchants.json` : s'ils diffèrent de `merchant_id`, `name`, `city`,
   `category`, `latitude`, `longitude`, adaptez `MERCHANT_ID` (Partie 2) et `merchant_schema` (Partie 3) ;
3. si `merchants.json` est un tableau JSON (`[ {...}, {...} ]`) et non une ligne par objet, activez
   `.option("multiLine", True)` dans la Partie 3.

## Explication de chaque étape

Le dossier [`docs/etapes/`](docs/etapes/README.md) explique chaque partie du projet : ce qui est fait, dans quel fichier,
comment le lancer et comment interpréter les résultats.

## Jalon 2 : lancement

L'image a changé (GraphFrames, networkx) : la reconstruire une fois.

```bash
docker compose up -d --build
```

Puis, dans JupyterLab, exécuter dans l'ordre :

1. `notebooks/partie4_streaming.ipynb` : lance le producteur (20 évt/s), sinks console/mémoire/Bronze,
   compte par ville et statut, démonstration du watermark avec deux événements en retard de 5 et 15 minutes.
   Les sorties du sink console se lisent dans `docker compose logs -f --no-log-prefix jupyter`.
2. `notebooks/partie5_pipeline.ipynb` : Silver, fenêtres tumbling/sliding/session, table Delta Gold,
   `DESCRIBE HISTORY`, arrêt de 2 minutes puis reprise au bon offset, preuve sans perte ni doublon.
3. `notebooks/partie6_graphframes.ipynb` : graphe comptes–appareils–commerçants, motifs `find()`, export Parquet,
   lancement de GraphX (Scala), comparaison, cas suspects, exports Gold, visualisation.
   Par défaut le graphe est construit sur la Silver du jalon 1 (`SAHLPAY_GRAPH_SOURCE=history`, résultats
   reproductibles) ; `stream` ou `both` utilisent aussi la Silver du streaming.

Chaque notebook du jalon 2 utilise 2 cœurs sur 4 (`spark.cores.max=2`) : deux applications peuvent tourner en même
temps (par exemple le pipeline continu et le notebook de la Partie 6). Arrêter les sessions des Parties 1 à 3,
qui prennent les 4 cœurs.

### Pipeline en continu (avant une démonstration)

```bash
docker compose exec -d jupyter python producer/producer.py --mode kafka --rate 20 \
    --bootstrap kafka:9092 --merchants data/merchants.json
docker compose exec -d jupyter python streaming/run_pipeline.py
docker compose exec jupyter tail -f outputs/pipeline.log
```

Les fenêtres tumbling apparaissent dans la table Delta dès le premier micro-batch (MERGE) ; les sessions fermées
apparaissent après environ 15 minutes. Arrêt : `docker compose exec jupyter pkill -f run_pipeline.py` puis
`pkill -f producer.py`. Ne pas exécuter le notebook de la Partie 5 en même temps (mêmes checkpoints).

### GraphX en Scala

```bash
docker compose exec jupyter bash graphx/run_graphx.sh                         # sur le cluster
docker compose exec -e MASTER=local[2] jupyter bash graphx/run_graphx.sh      # si le cluster est occupé
```
Le script lit `lake/silver/graph/` (écrit par la section 4 du notebook de la Partie 6) et écrit dans
`lake/gold/graphx/`. Le notebook de la Partie 6 le lance lui-même (section 5).

### Repartir de zéro pour le streaming

```bash
docker compose run --rm --entrypoint mc mc rm --recursive --force local/lake/checkpoints/ \
    local/lake/bronze/transactions_raw/ local/lake/silver/transactions_clean/ local/lake/gold/
```

## Captures du jalon 2

| Capture | Où la faire |
| --- | --- |
| Sink console avec plusieurs micro-batches | `docker compose logs -f --no-log-prefix jupyter` pendant la Partie 4 |
| Fichiers JSON de la couche Bronze | Partie 4, section 4, ou console MinIO `lake/bronze/transactions_raw/` |
| Démonstration du watermark | Partie 4, section 6 |
| `mc ls --recursive local/lake/` (Bronze, Silver, Gold) | `docker compose run --rm --entrypoint mc mc ls --recursive local/lake/` |
| `DESCRIBE HISTORY` de la table Delta Gold | Partie 5, section 5 |
| Offsets du checkpoint avant/après redémarrage | Partie 5, section 6 |
| `kafka-consumer-groups.sh --describe` | commandes de la Partie 5, section 6 |
| Spark UI, onglet Structured Streaming | <http://localhost:4040> (ou 4041 si deux applications) |
| Modèle du graphe, motif, GraphX, cas suspects, comparaison, exports | Partie 6, sections 2, 3, 5, 6, 7, 8 |
| Visualisation d'un sous-graphe suspect | `outputs/partie6_sous_graphes_suspects.png` |

## Captures du jalon 1

| Capture | Où la faire |
| --- | --- |
| Spark Master UI avec 2 Workers `ALIVE` | <http://localhost:8080> |
| Bucket `lake` dans MinIO | <http://localhost:9001> (identifiants du fichier `.env`) |
| Sortie de la SparkSession (version, master, appName, defaultParallelism) | Partie 1, première cellule |
| DAG et stages du job `aggregateByKey` | <http://localhost:4040> → Jobs → « Total et moyenne par ville » → DAG Visualization |
| Lineage `toDebugString()` | Partie 2, section 6 (copie aussi dans `outputs/partie2_lineage.txt`) |
| DAG de la jointure (BroadcastHashJoin) | <http://localhost:4040> → SQL / DataFrame |
| Sortie de `explain(True)` | Partie 3, section 6 (copie dans `outputs/partie3_explain_jointure.txt`) |
| Parquet partitionné `city=...` | Console MinIO → `lake/silver/transactions_history/` |
| Arborescence du lac | `docker compose run --rm --entrypoint mc mc ls --recursive local/lake/` |

## Application web SahlPay Console

Tableau de bord web branché sur les données réelles du projet : tables Silver et Gold du lac MinIO
(export PySpark) et topic Kafka en direct. Sept pages : vue d'ensemble, flux en direct, villes,
commerçants, KPI Gold du streaming (Delta), cas suspects des graphes, pipeline et lac.

```bash
docker compose up -d jupyter api                              # monte le dossier dashboard/
docker compose exec jupyter python3 dashboard/export_data.py  # lac -> dashboard/data/sahlpay.json
```

Puis ouvrir **http://localhost:8000/dashboard**. Détails : [docs/etapes/07_application_web.md](docs/etapes/07_application_web.md).

## Application mobile SahlPay Wallet

L'application Android (dossier `mobile/`) est un portefeuille au design de Samsung Wallet / Apple Wallet :
cartes empilées, solde, paiement d'un commerçant, transfert, historique et analyses. Chaque paiement est
envoyé à l'API (`api/server.py`, port 8000), qui le publie dans le topic `transactions` au même format que
`producer.py` : `INITIATED -> AUTHORIZED -> COMPLETED`, ou `INITIATED -> REJECTED` au-delà du plafond.

```text
Téléphone (même Wi-Fi) ──HTTP──> api :8000 ──> Kafka topic transactions ──> Spark (jalon 2)
```

Un paiement fait hors ligne reste en attente sur le téléphone puis part avec son heure d'origine :
c'est un événement en retard, que le watermark du jalon 2 doit traiter.

Sur iPhone, ouvrez `http://<IP du PC>:8000` dans Safari, puis Partager → Sur l'écran d'accueil : l'API sert aussi
l'application. Installation, configuration et test : voir [mobile/README.md](mobile/README.md).

## Commandes utiles

```bash
docker compose logs -f spark-master            # journaux d'un service
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --describe --topic transactions            # vérifier les 3 partitions
docker compose run --rm --entrypoint mc mc ls --recursive local/lake/
curl http://localhost:8000/health              # état de l'API mobile et de Kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic transactions --from-beginning | grep TX-APP   # voir les paiements venus du téléphone
docker compose stop                            # arrêter en gardant les données
docker compose down -v                         # tout supprimer, y compris les données MinIO
```

## Dépannage

| Problème | Cause probable et solution |
| --- | --- |
| Un seul Worker (ou aucun) sur le port 8080 | Mémoire Docker insuffisante : augmenter la mémoire de Docker Desktop, ou baisser `SPARK_WORKER_MEMORY` à `1g` dans `.env` puis `docker compose up -d` |
| Le notebook reste bloqué sur « Initial job has not accepted any resources » | Les Workers n'ont pas assez de cœurs ou de mémoire libres : arrêter les autres SparkSession ouvertes (`spark.stop()` dans les autres notebooks) |
| `PYTHON_VERSION_MISMATCH` | Le Driver et les Executors n'utilisent pas la même image : relancer `docker compose up -d --build` |
| `ClassNotFoundException: S3AFileSystem` | L'image n'a pas été reconstruite : `docker compose build --no-cache` |
| `Path does not exist: s3a://lake/bronze/history/...` | Les étapes 3 et 4 du lancement n'ont pas été faites |
| `Initial job has not accepted any resources` au jalon 2 | 4 cœurs déjà pris : arrêter les sessions des Parties 1-3 (`spark.stop()`) ou le pipeline continu |
| `ModuleNotFoundError: graphframes` | Image non reconstruite : `docker compose up -d --build` |
| `Concurrent update to the log` / checkpoint déjà utilisé | Le notebook Partie 5 et `run_pipeline.py` tournent en même temps : en arrêter un |
| Pas de ligne dans `gold/device_sessions` | Normal pendant ~15 min : une session n'est écrite qu'une fois fermée et dépassée par le watermark |
| Port déjà utilisé | Changer le port à gauche dans `docker-compose.yml` (par exemple `"18080:8080"`) |
