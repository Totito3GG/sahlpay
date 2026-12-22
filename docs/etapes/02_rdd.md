# Étape 2 : traitement batch avec SparkCore (RDD)

**Fichier :** `notebooks/partie2_rdd.ipynb`. **Donnée :** `lake/bronze/history/transactions_history.jsonl`,
50 000 événements générés par `producer.py --mode file --n 50000`.

## Étapes

1. **Chargement** : `sc.textFile()` puis `json.loads` sur chaque ligne. Les lignes illisibles sont comptées et écartées.
2. **Filtre** : `filter` garde les événements `COMPLETED` (15 798, doublons compris). Le RDD est mis en cache car il
   sert à toutes les questions suivantes.
3. **Montant total par ville** : `map` vers `(city, amount)` puis `reduceByKey`. Casablanca arrive en tête avec
   1 471 886,03 MAD.
4. **Montant moyen par ville en un seul passage** : `aggregateByKey` avec un accumulateur `(somme, nombre)`.
   `seqOp` met à jour l'accumulateur dans chaque partition, `combOp` fusionne les accumulateurs après le shuffle.
5. **Top 5 des commerçants** : `takeOrdered(5, key=...)` sur le nombre de paiements validés. Les noms sont envoyés aux
   Executors par une variable `broadcast`.
6. **Lineage** : `toDebugString()`. Le `+-` marque une frontière de shuffle, donc un nouveau stage.
7. **DAG et stages** : lus dans la Spark UI (<http://localhost:4040>, onglet Jobs).

## Interprétation

- **Transformations** (paresseuses, construisent le DAG) : `textFile`, `map`, `filter`, `mapValues` (étroites) ;
  `reduceByKey`, `aggregateByKey` (larges, provoquent un shuffle).
- **Actions** (déclenchent un job) : `count`, `take`, `collect`, `takeOrdered`.
- **Shuffle** : le job « total et moyenne par ville » a 2 stages. Le stage 1 pré-agrège chaque ville dans sa
  partition, le stage 2 regroupe par le réseau les sommes partielles d'une même ville.
- **Tolérance aux pannes** : un RDD garde sa recette (le lineage), pas ses données. Une partition perdue est recalculée
  à partir du fichier source.

## Point d'attention

Le fichier brut contient environ 2 % de doublons (1 028 événements). La Partie 2 calcule sur ce brut, comme demandé.
Les doublons sont retirés dans la Silver (Partie 3) et dans le streaming (Partie 5).
