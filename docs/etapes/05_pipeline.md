# Étape 5 : pipeline de production Spark-Kafka

**Fichiers :** `notebooks/partie5_pipeline.ipynb`, `notebooks/sahlpay_pipeline.py` (toutes les requêtes),
`streaming/run_pipeline.py` (même pipeline en continu, en arrière-plan).

## Les requêtes

| Requête | Traitement | Sortie | Checkpoint |
| --- | --- | --- | --- |
| `bronze` | JSON brut | `bronze/transactions_raw/` | `checkpoints/bronze` |
| `silver` | nettoyage, dédoublonnage, enrichissement | `silver/transactions_clean/` (par city, date) | `checkpoints/silver` |
| `gold_kpi` | fenêtre tumbling de 10 min par ville | Delta `gold/kpi_city_10min/` (MERGE) | `checkpoints/gold_kpi` |
| `reject_rate` | fenêtre sliding de 10 min glissant toutes les 5 min : taux de rejet | mémoire ou console | `checkpoints/reject_rate_*` |
| `sessions` | `session_window` de 5 min par `device_id` | `gold/device_sessions/` | `checkpoints/sessions` |

## Étapes du notebook

1. **Nettoyage** : suppression des lignes illisibles (null après `from_json`), du montant ≤ 0 et des champs manquants.
2. **Dédoublonnage** : `withWatermark("event_time", "10 minutes")` puis
   `dropDuplicates(["tx_id", "status", "event_time"])`. Mettre `event_time` dans la clé permet à Spark de supprimer
   l'état d'une clé dès que le watermark la dépasse, donc la mémoire reste bornée.
3. **Enrichissement** : jointure stream-static avec `merchants` (broadcast, `left` pour garder les P2P), puis ajout de
   `amount_band` et de `date`.
4. **Silver** : Parquet partitionné par `city` et `date`, avec un contrôle de doublons (0 attendu).
5. **Fenêtres** : une transaction est comptée sur son statut terminal (`COMPLETED` ou `REJECTED`), sinon elle serait
   comptée trois fois.
   - Tumbling : nombre de transactions et montant total.
   - Sliding : taux de rejet ; chaque événement appartient à 2 fenêtres.
   - Session : durée, nombre de transactions et nombre de comptes. Seul le mode `append` est accepté : une session
     n'est écrite qu'une fois fermée, environ 15 minutes après son début. L'appareil partagé `D-fr0d01`, utilisé en
     continu, garde une session ouverte ; le même calcul en batch sur la Silver le fait apparaître.
6. **Gold Delta** : `foreachBatch` fait un `MERGE` sur `(window_start, city)`. Chaque micro-batch crée une version de la
   table, visible avec `DESCRIBE HISTORY`. La table est relue en batch, y compris en time travel (`versionAsOf`).
7. **Reprise après arrêt** :
   1. arrêt de la requête Silver et lecture du checkpoint (`offsets/<n>` et `commits/<n>`) ;
   2. attente de 2 minutes pendant que le producteur continue ; calcul du nombre de messages non lus ;
   3. redémarrage avec le même checkpoint : le premier batch commence exactement aux offsets de l'arrêt ;
   4. preuve : Kafka relu en batch jusqu'aux offsets commités, avec le même nettoyage, puis comparaison clé par clé avec
      la Silver. On doit trouver 0 doublon et 0 ligne en trop ; les seules lignes manquantes sont les événements
      arrivés avec plus de 10 minutes de retard.
8. **Consumer groups** :
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group <sahlpay-silver-...>
   ```
   Le groupe Spark n'a pas d'offset validé dans Kafka : Spark garde sa position dans le checkpoint, pas dans Kafka.

## Comment le pipeline garantit l'exactly-once

1. **Source rejouable** : Kafka conserve les messages.
2. **Checkpoint** : `offsets/` est écrit avant le traitement d'un batch, `commits/` après ; `state/` contient l'état des
   agrégations.
3. **Sink idempotent ou transactionnel** : `_spark_metadata` pour les fichiers, `_delta_log` pour Delta, MERGE
   idempotent sur la clé de fenêtre.

Le sink console n'offre pas cette garantie : un batch rejoué après une panne est affiché une deuxième fois.

## Lancer le pipeline en continu

```bash
docker compose exec -d jupyter python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --merchants data/merchants.json
docker compose exec -d jupyter python streaming/run_pipeline.py
docker compose exec jupyter tail -f outputs/pipeline.log
```
Ne pas lancer le notebook de la Partie 5 en même temps : les deux utilisent les mêmes checkpoints.
