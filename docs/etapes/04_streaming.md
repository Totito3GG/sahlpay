# Étape 4 : Structured Streaming depuis Kafka

**Fichiers :** `notebooks/partie4_streaming.ipynb`, `notebooks/sahlpay_streaming.py` (lecture Kafka, schéma,
producteur, outils), `notebooks/sahlpay_pipeline.py` (requête Bronze).

## Principe : la table infinie

Spark voit le topic Kafka comme une table à laquelle chaque micro-batch ajoute des lignes. On écrit la requête comme en
batch, et Spark l'exécute de façon incrémentale : **source → transformation → sink**.

## Étapes du notebook

1. **Producteur** : `start_producer(rate=20)` lance `producer.py --mode kafka --rate 20` en arrière-plan. Son journal
   est dans `outputs/producer.log`.
2. **Source** : `spark.readStream.format("kafka")` sur le topic `transactions`. Les colonnes sont celles du message
   (`key`, `value`, `topic`, `partition`, `offset`, `timestamp`). `isStreaming` vaut `True`.
3. **Parsing** : `from_json(value, TX_SCHEMA)`, avec le même schéma qu'en Partie 3. On garde `kafka_time`, `partition`
   et `offset` pour mesurer les retards et prouver la reprise.
4. **Sink console** en `append`, avec un trigger de 10 s (environ 200 événements par micro-batch). La sortie s'affiche
   dans les journaux du conteneur : `docker compose logs -f --no-log-prefix jupyter`. Une copie dans un sink `memory`
   permet de l'interroger en SQL depuis le notebook.
5. **Bronze** : le JSON brut avec sa partition et son offset, écrit dans `lake/bronze/transactions_raw/` avec son propre
   checkpoint `lake/checkpoints/bronze/`.
6. **Compte par ville et statut** en `complete` : toute la petite table résultat est réécrite à chaque micro-batch.
7. **Watermark de 10 minutes** : agrégation par fenêtre de 5 minutes en `update`, puis publication manuelle de deux
   événements de test, en retard de 5 minutes et de 15 minutes.
8. **Traitement continu** : démonstration de 20 secondes avec `trigger(continuous="1 second")`.

## Ce que montre le watermark

Watermark = `max(event_time) − 10 minutes`, recalculé à chaque micro-batch.

| Requête | Retard de 5 min | Retard de 15 min |
| --- | --- | --- |
| Fenêtre de 5 min, `update` + watermark | compté | **ignoré** (antérieur au watermark) |
| Ville × statut, `complete` | compté | compté : en `complete`, le watermark n'a aucun effet |
| Bronze (sans état) | archivé | archivé |

Un événement en retard de 15 minutes est donc conservé en Bronze, mais exclu des indicateurs par fenêtre.

## Rappels

- **Modes de sortie** : `append` écrit les nouvelles lignes définitives, `update` les lignes modifiées par le batch,
  `complete` toute la table (agrégations seulement).
- **Micro-batch ou continu** : le micro-batch a une latence d'environ une seconde, accepte toutes les opérations et
  garantit l'exactly-once. Le continu descend à quelques millisecondes, mais sans état et en at-least-once.
