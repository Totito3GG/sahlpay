# Résultats de test de la Partie 6

Exécution hors Docker, le 22/12/2026, pour valider le code avant la soutenance :
- même historique que le jalon 1 (`producer.py --mode file --n 50000`, graine 42 : 15 798 COMPLETED avec doublons,
  1 471 886,03 MAD pour Casablanca, identique aux sorties de `partie2_rdd.ipynb`) ;
- notebook `partie6_graphframes.ipynb` exécuté en mode local (Spark 4.1 + GraphFrames 0.12.3, même API) ;
- `graphx/GraphXAnalysis.scala` exécuté avec `spark-shell` de Spark 3.5.3 (Scala 2.12).

Dans Docker (Spark 3.5.3 + GraphFrames 0.8.3) les chiffres doivent être les mêmes ; seuls les temps changent.
