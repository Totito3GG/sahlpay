# Étape 1 : cluster et positionnement de Spark

**Fichiers :** `docker-compose.yml`, `docker/spark/Dockerfile`, `notebooks/partie1_cluster.ipynb`,
`notebooks/sahlpay_spark.py`.

## Ce qui est déployé

| Service | Rôle | Port |
| --- | --- | --- |
| `spark-master` | Cluster Manager (mode standalone) : enregistre les Workers et attribue les ressources | 8080 |
| `spark-worker-1`, `spark-worker-2` | un Executor chacun : 2 cœurs, 2 Go | 8081, 8082 |
| `jupyter` | notebooks PySpark ; le **Driver** tourne ici | 8888, Spark UI 4040-4043 |
| `kafka` | bus de messages (mode KRaft, sans ZooKeeper) | 9092 |
| `kafka-init` | crée le topic `transactions` à 3 partitions au démarrage | - |
| `minio` | stockage S3 | 9000, console 9001 |
| `mc` | client MinIO : crée le bucket `lake` au démarrage | - |
| `api` | passerelle de l'application mobile, publie dans Kafka | 8000 |

Une seule image (`docker/spark/Dockerfile`) sert au Master, aux Workers et à Jupyter. Le Driver et les Executors ont
donc la même version de Python, ce qu'exige PySpark. L'image contient aussi les jars du connecteur Kafka, de S3A
(MinIO), de Delta Lake et de GraphFrames.

## Étapes du notebook

1. **Session Spark** (`get_spark()` dans `sahlpay_spark.py`) : connexion à `spark://spark-master:7077`, configuration
   S3A vers MinIO, extensions Delta. La cellule affiche la version, le master, l'appName et
   `sc.defaultParallelism` (4 = 2 Workers × 2 cœurs).
2. **Job de vérification** : un petit calcul distribué affiche sur quel Worker chaque tâche a tourné.
3. **Bucket et topic** : vérification du bucket `lake` dans MinIO et du topic `transactions` (partitions 0, 1, 2).

## Résultat attendu

Spark Master UI (<http://localhost:8080>) avec **2 Workers ALIVE** ; console MinIO (<http://localhost:9001>) avec le
bucket `lake`.

## Questions du sujet

- **Driver** : exécute le programme, construit le DAG, le découpe en stages et tâches et les planifie.
  **SparkContext / SparkSession** : point d'entrée du Driver vers le cluster. **Cluster Manager** : attribue cœurs et
  mémoire. **Executors** : exécutent les tâches sur les partitions et gardent le cache.
- **Deux limites de MapReduce corrigées par Spark :** les résultats intermédiaires restent en mémoire au lieu d'être
  écrits sur disque entre deux étapes (le RDD `completed` mis en cache sert à toutes les questions de la Partie 2) ;
  le même moteur fait le batch, le streaming et les graphes, là où MapReduce ne fait que du batch.
