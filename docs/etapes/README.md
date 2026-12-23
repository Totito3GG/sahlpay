# Explication du projet, étape par étape

Chaque fichier explique une partie du sujet : ce qui est fait, dans quel fichier, comment le lancer, ce qu'on
obtient et comment l'interpréter. Les commandes supposent que l'environnement tourne (`docker compose up -d --build`,
voir le [README](../../README.md)).

| Étape | Fichier | Code | Jalon |
| --- | --- | --- | --- |
| 1. Cluster et positionnement de Spark | [01_cluster.md](01_cluster.md) | `docker-compose.yml`, `partie1_cluster.ipynb` | 1 |
| 2. Batch avec SparkCore (RDD) | [02_rdd.md](02_rdd.md) | `partie2_rdd.ipynb` | 1 |
| 3. Spark SQL et DataFrames | [03_sql_dataframes.md](03_sql_dataframes.md) | `partie3_sql_dataframes.ipynb` | 1 |
| 4. Structured Streaming depuis Kafka | [04_streaming.md](04_streaming.md) | `partie4_streaming.ipynb`, `sahlpay_streaming.py` | 2 |
| 5. Pipeline de production Spark-Kafka | [05_pipeline.md](05_pipeline.md) | `partie5_pipeline.ipynb`, `sahlpay_pipeline.py`, `streaming/run_pipeline.py` | 2 |
| 6. Graphes avec GraphFrames et GraphX | [06_graphes.md](06_graphes.md) | `partie6_graphframes.ipynb`, `graphx/GraphXAnalysis.scala` | 2 |
| 7. Application web SahlPay Console | [07_application_web.md](07_application_web.md) | `dashboard/index.html`, `dashboard/export_data.py`, `api/server.py` | 2 |

Ordre d'exécution : Partie 1 → 2 → 3 (crée la Silver utilisée par le graphe) → 4 → 5 → 6.

## Le lac de données à la fin du projet

```text
lake/
  reference/merchants.json                 référentiel des 300 commerçants
  bronze/history/                           historique de 50 000 événements (Partie 2)
  bronze/transactions_raw/                  flux Kafka brut en JSON (Parties 4-5)
  silver/transactions_history/              historique nettoyé, Parquet par city (Partie 3)
  silver/transactions_clean/                flux nettoyé et enrichi, Parquet par city et date (Partie 5)
  silver/graph/vertices, edges              graphe exporté pour GraphX (Partie 6)
  gold/kpi_city_10min/                      Delta Lake : KPI par ville et fenêtre de 10 min (Partie 5)
  gold/device_sessions/                     sessions par appareil (Partie 5)
  gold/graph_analysis/anomaly_type=.../     cas inhabituels (Partie 6)
  gold/graph_metrics/                       métriques par compte (Partie 6)
  gold/graphx/                              résultats GraphX : degrés, composantes, PageRank, temps (Partie 6)
  checkpoints/<requête>/                    offsets, commits et état de chaque requête streaming
```
