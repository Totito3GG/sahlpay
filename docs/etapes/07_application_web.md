# Étape 7 : application web SahlPay Console

Cette étape ajoute une application web de suivi au projet. Elle affiche les données
réelles du lac MinIO et le flux Kafka en direct. Aucune donnée n'est inventée :
chaque chiffre vient d'une table produite par les étapes 3 à 6.

Adresse : **http://localhost:8000/dashboard** (servie par le service `api`).

## Lancement

Stack démarrée, notebooks des Parties 3 à 6 exécutés :

```bash
# 1. Prendre en compte les nouveaux volumes (dossier dashboard monté dans jupyter et api)
docker compose up -d jupyter api

# 2. Exporter les tables du lac vers dashboard/data/sahlpay.json (environ 2 minutes)
docker compose exec jupyter python3 dashboard/export_data.py

# 3. Ouvrir http://localhost:8000/dashboard
```

Pour voir le flux en direct, il faut du trafic dans Kafka :

```bash
docker compose exec jupyter python3 producer/producer.py --mode kafka --bootstrap kafka:9092 \
    --merchants data/merchants.json --rate 20
```

Après une nouvelle exécution du pipeline ou des notebooks, relancer l'étape 2, puis le
bouton « Recharger les données » (en bas de la barre latérale).

## Architecture

```
            ┌───────────────────────── lac MinIO (s3a://lake) ─────────────────────────┐
            │ silver/transactions_history   gold/kpi_city_10min (Delta)                  │
            │ silver/transactions_clean     gold/graph_analysis   gold/graph_metrics     │
            └──────────────┬───────────────────────────────────────────────────────────┘
                           │ dashboard/export_data.py (PySpark, cluster Spark)
                           ▼
                 dashboard/data/sahlpay.json ──► GET /dashboard/data/sahlpay.json ─┐
                                                                                   │
Kafka « transactions » ──► api/server.py (LiveFeed, assign) ──► GET /api/live ─────┤
                                     ▲                                             ▼
                                     └──────── POST /transactions ◄──── dashboard/index.html
```

Deux sources, deux rythmes :

| Source | Rafraîchissement | Pages |
|---|---|---|
| Export du lac (`sahlpay.json`) | à chaque lancement de `export_data.py` | Vue d'ensemble, Villes, Commerçants, KPI Gold, Fraude, Pipeline |
| Topic Kafka (`/api/live`) | toutes les 2 secondes | En direct, Pipeline (compteur Kafka) |

### Pourquoi un export plutôt qu'une requête Spark à chaque affichage

Une requête Spark prend plusieurs secondes (création de la session, planification, tâches
sur les Executors). Le tableau de bord lit donc un instantané des tables Gold et Silver,
comme le ferait une couche de restitution. Le calcul reste fait par Spark sur le cluster ;
la page ne fait que de l'affichage.

### Lecture de Kafka sans consumer group

`LiveFeed` (dans `api/server.py`) lit le topic avec `assign()` et `group_id=None`, comme le
connecteur Kafka de Spark. Aucun offset n'est validé dans Kafka : la console observe le topic
sans rien changer pour le pipeline. Au démarrage, elle relit les 400 derniers messages de
chaque partition, puis suit le topic. Les offsets de fin (`end_offsets`) donnent le nombre
total de messages par partition.

## Les pages

| Page | Contenu | Table lue |
|---|---|---|
| Vue d'ensemble | montant encaissé, transactions validées, taux de rejet, ticket moyen, courbe horaire, canaux, types | `silver/transactions_history` |
| En direct | derniers événements Kafka, débit par minute, offsets par partition, envoi d'un paiement test | topic `transactions` |
| Villes | validées, rejetées, taux de rejet, ticket moyen ; carte de chaleur catégorie × ville | Silver + `reference/merchants.json` |
| Commerçants | top 10 des commerçants et total par catégorie | Silver + merchants (jointure P2M) |
| KPI Gold streaming | fenêtres de 10 min, historique Delta (une version MERGE par micro-batch) | `gold/kpi_city_10min` (Delta) |
| Fraude & graphes | les 9 cas suspects, seuils, PageRank, temps GraphX contre GraphFrames | `gold/graph_analysis`, `gold/graph_metrics`, `gold/graphx/timings` |
| Pipeline & lac | nombre de lignes de chaque couche, sommets et arêtes, temps des Parties 2 et 3 | toutes les couches + `outputs/` |

## Règles de calcul (identiques aux notebooks)

- **Transaction validée** : un événement `COMPLETED`. **Rejetée** : un événement `REJECTED`.
- **Taux de rejet** = rejetées / (validées + rejetées), au niveau de la transaction.
- **Montant encaissé** : somme de `amount_mad` des événements `COMPLETED`.
- **Pas de la courbe** : 1 heure si les données couvrent plus de 2 jours (historique de 14 jours).
- Une table absente (pipeline pas encore lancé) est marquée `"disponible": false` dans le JSON ;
  la page correspondante explique quoi lancer.

## Valeurs obtenues sur le cluster (export du 23/12)

| Indicateur | Valeur |
|---|---|
| Silver historique | 48 972 événements, 16 668 transactions |
| Validées / rejetées | 15 475 / 1 192 (taux 7,2 %) |
| Montant encaissé | 4 521 635,95 MAD (ticket moyen 292,19 MAD) |
| Bronze / Silver streaming | 9 252 / 8 875 lignes |
| Gold Delta | 22 lignes (3 fenêtres × villes), 10 versions : 1 WRITE puis 9 MERGE |
| Graphe | 10 877 sommets ; 9 cas suspects, 0 faux positif |

## Design

- Barre latérale sombre flottante avec infobulles, page active en pastille lavande.
- Cartes blanches arrondies sur fond lavande, vignettes pastel pour les cas suspects.
- Graphiques en SVG faits à la main (aucune bibliothèque) : courbe avec réticule et infobulle,
  barres, anneaux, carte de chaleur. Couleurs catégorielles vérifiées pour le daltonisme.
- Police Inter, chiffres tabulaires, format français (espaces des milliers, virgule décimale).
- Mise en page responsive : la barre passe en bas de l'écran sur téléphone.
- Animations d'entrée désactivées si le système demande moins d'animations.

## Fichiers

| Fichier | Rôle |
|---|---|
| `dashboard/index.html` | l'application (HTML, CSS et JavaScript dans un seul fichier) |
| `dashboard/export_data.py` | export PySpark du lac vers `dashboard/data/sahlpay.json` |
| `dashboard/data/sahlpay.json` | dernier export (celui du 23/12 est fourni) |
| `api/server.py` | routes `/dashboard`, `/dashboard/data/sahlpay.json`, `/api/live` |
| `docker-compose.yml` | volume `./dashboard` dans `jupyter` et `api` |
