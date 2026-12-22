# Étape 6 : analyse de graphes avec GraphFrames et GraphX

**Fichiers :** `notebooks/partie6_graphframes.ipynb` (PySpark), `graphx/GraphXAnalysis.scala` (Scala),
`graphx/run_graphx.sh` (lancement). Résultats de validation : `docs/resultats_partie6_test_local/`.

## 1. Préparation des sommets et des arêtes

Source : Silver de la Partie 3 (`SAHLPAY_GRAPH_SOURCE=history`, valeur par défaut). `stream` utilise la Silver du
streaming, `both` les deux.

| Sommets | Nombre | Arête | src → dst | Transactions retenues | Nombre |
| --- | --- | --- | --- | --- | --- |
| wallet | 4 946 | `USES_DEVICE` | compte → appareil | toutes, même rejetées | 5 655 |
| device | 5 631 | `PAYS` | compte → commerçant | P2M `COMPLETED` | 9 402 |
| merchant | 300 | `TRANSFERS_TO` | compte → compte | P2P `COMPLETED` | 5 923 |

Les arêtes sont agrégées avec `nb_tx` et `montant_total_mad`. Les arêtes orphelines (extrémité absente des sommets)
sont exclues, et des contrôles vérifient qu'il n'y a ni identifiant en double ni arête orpheline.

## 2. Motifs avec GraphFrames

- **Appareil partagé** : `(a)-[]->(d); (b)-[]->(d)` avec `a.id < b.id`, pour ne garder chaque paire qu'une fois.
  `D-fr0d01` est utilisé par 25 comptes, soit 300 paires.
- **Transferts circulaires** : `(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)` avec `a.id < b.id AND a.id < c.id`, pour ne
  garder qu'une rotation. On trouve 5 triangles : les 4 cycles injectés, parcourus plusieurs fois avec des montants
  proches, et 1 triangle formé par hasard (un seul transfert par arête, montants très différents).
- **Chaînes compte → compte → commerçant** : motif descriptif (10 770 chaînes), comportement normal d'un portefeuille.
- **Degrés** : un `inDegree` élevé signale un compte collecteur. W-14577 a 98 expéditeurs distincts, W-11663 en a 94
  et W-12064 91 ; hors scénarios, le maximum observé est de 8.

## 3. Export pour GraphX

Chaque sommet reçoit un `VertexId` Long (`row_number()` sur `(type, id)`), écrit dans `lake/silver/graph/vertices`
et `edges`.

## 4. GraphX en Scala

```bash
docker compose exec jupyter bash graphx/run_graphx.sh                       # sur le cluster
docker compose exec -e MASTER=local[2] jupyter bash graphx/run_graphx.sh    # si le cluster est occupé
```
Le script construit `Graph(verticesRDD, edgesRDD)`, extrait le sous-graphe des transferts avec `subgraph`, puis calcule
`degrees`, `connectedComponents` et `pageRank`. Les résultats sont écrits dans `lake/gold/graphx/`. Le notebook
lance aussi ce script dans sa section 5.

## 5. Comparaison GraphX / GraphFrames (même sous-graphe)

- Degrés identiques compte par compte, même nombre de composantes connexes (556), même top 10 PageRank.
- GraphFrames est plus lent (conversions DataFrame ↔ RDD, jointures) mais offre les motifs `find()` et accepte des
  identifiants texte. GraphX impose Scala, des RDD typés et un `VertexId` Long.
- La centralité est un indicateur de structure, pas une preuve de fraude.

## 6. Anomalies : seuils explicites et faux positifs

| Anomalie | Seuil |
| --- | --- |
| `appareil_partage` | au moins 3 comptes distincts sur un appareil |
| `compte_collecteur` | au moins 20 expéditeurs distincts |
| `cycle_transferts` | cycle parcouru au moins 2 fois, écart des montants moyens d'au plus 1,25 |
| `composante_appareils` | au moins 4 comptes dans une composante du graphe comptes-appareils |

La vérité terrain est obtenue en recréant le générateur avec la même graine (42). Les 9 scénarios injectés sont
retrouvés, sans faux positif. Le tableau de sensibilité montre l'effet des seuils plus bas : avec 5 expéditeurs au
lieu de 20, on obtiendrait 31 faux positifs.

## 7. Restitution

- `lake/gold/graph_analysis/` : cas inhabituels motivés, partitionnés par `anomaly_type` ;
- `lake/gold/graph_metrics/` : degrés, PageRank, composante et drapeaux pour chaque compte ;
- `outputs/partie6_sous_graphes_suspects.png` et `outputs/partie6_tableau_de_bord.png` : visualisations.

## Limites

Les arêtes agrégées perdent l'ordre temporel. Les seuils sont fixés à la main sur des données simulées. Un cas signalé
reste à vérifier par la conformité : ce n'est pas une preuve de fraude.
