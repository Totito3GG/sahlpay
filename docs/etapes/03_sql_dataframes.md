# Étape 3 : Spark SQL et DataFrames

**Fichier :** `notebooks/partie3_sql_dataframes.ipynb`.

## Étapes

1. **Lecture avec un schéma explicite** (`StructType`) pour `transactions_history.jsonl` et `merchants.json` : pas
   d'inférence, donc une seule lecture du fichier et des types garantis.
2. **Même calcul qu'en Partie 2** avec l'API DataFrame (`groupBy().agg()`), puis en SQL
   (`createOrReplaceTempView` + `spark.sql`). Résultat identique au RDD (écart de 0,0 MAD).
3. **Jointure P2M × merchants** : montant encaissé par catégorie et par ville.
4. **UDF `amount_band`** (micro < 50 MAD, standard de 50 à 2 000 MAD, élevé > 2 000 MAD), comparée à la version
   `when/otherwise`. Même résultat, mais la version sans UDF est plus rapide : l'UDF ajoute un opérateur
   `BatchEvalPython` qui envoie chaque ligne à un processus Python, et Catalyst ne peut pas l'optimiser.
5. **Écriture Silver** : données dédoublonnées et nettoyées, en Parquet dans `lake/silver/transactions_history/`,
   partitionnées par `city` (50 000 lignes en Bronze, 48 972 en Silver).
6. **`explain(True)` sur la jointure** : plan logique, plan optimisé par Catalyst (filtres fusionnés et poussés vers la
   lecture, `PushedFilters`) et plan physique en **BroadcastHashJoin** (le référentiel de 300 lignes est diffusé à
   chaque Executor). Sans broadcast, Spark choisit un SortMergeJoin, plus lent.
7. **Comparaison des temps** (médiane de plusieurs exécutions) : DataFrame et SQL environ 1,9 fois plus rapides que le
   RDD, grâce à Catalyst (optimisation du plan) et Tungsten (format binaire, génération de code).

## RDD, DataFrame et Dataset

| | RDD | DataFrame | Dataset |
| --- | --- | --- | --- |
| Typage | objets Python ou JVM | schéma vérifié à l'exécution | typé à la compilation (Scala et Java) |
| Optimisation | aucune | Catalyst + Tungsten | Catalyst + Tungsten |
| En PySpark | lambdas sérialisées vers Python | exécuté dans la JVM | n'existe pas (DataFrame = `Dataset[Row]`) |
