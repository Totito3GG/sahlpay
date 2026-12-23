# SahlPay Wallet (application Android)

Portefeuille mobile SahlPay, au design de Samsung Wallet / Apple Wallet, relié à la plateforme Big Data :
chaque paiement fait dans l'application arrive dans le topic Kafka `transactions`.

| Écran | Contenu |
| --- | --- |
| Accueil | Cartes empilées (portefeuille, carte virtuelle, épargne), solde, Payer / Envoyer / Recevoir / Recharger, activité récente |
| Payer | Les 300 commerçants de `data/merchants.json`, recherche et filtre par ville, pavé numérique |
| Envoyer | Transfert P2P vers un contact ou un numéro de wallet `W-12345` |
| Historique | Opérations par jour, recherche, filtres, détail avec le `tx_id` et les événements envoyés |
| Analyses | Mes dépenses sur 30 jours, compteur d'envois vers Kafka, résultats Spark du jalon 1 |
| Profil | Nom, ville, numéro de wallet, appareil, adresse de l'API et test de connexion |

## Comment l'application parle au pipeline

```text
Téléphone ──HTTP POST /transactions──> api (port 8000) ──> Kafka, topic transactions ──> Spark
```

L'API (`../api/server.py`) transforme chaque paiement en événements au format de `producer.py` :

```json
{"tx_id": "TX-APP8F182043", "type": "P2M", "payer_wallet": "W-10042", "payee_id": "M-225",
 "device_id": "D-3cd65e", "city": "Casablanca", "channel": "APP", "amount_mad": 86.5,
 "status": "COMPLETED", "event_time": "2026-12-01T23:36:05Z"}
```

- Un paiement donne `INITIATED`, `AUTHORIZED`, puis `COMPLETED`. Au-delà du plafond (15 000 MAD en P2M,
  20 000 MAD en P2P, comme dans le générateur), il donne `INITIATED` puis `REJECTED`.
- Les `tx_id` venant du téléphone commencent par `TX-APP`, pour les repérer dans Kafka et dans Spark.
- Sans réseau, le paiement reste **en attente** sur le téléphone. Il part dès que l'API répond, avec son heure
  d'origine : Spark le reçoit comme un **événement en retard**.
- Les recharges restent sur le téléphone : le cahier des charges ne prévoit que des événements P2M et P2P.
- Les opérations marquées « Exemple » sont des données de départ : elles ne sont jamais envoyées.

## 1. Obtenir l'APK

Poussez le dépôt sur GitHub. Le workflow `.github/workflows/build-apk.yml` compile les applications
(environ 3 minutes, onglet **Actions**) puis publie `SahlPay-Wallet.apk` et `SahlPay-Console.apk` dans l'onglet **Releases**.
Le workflow se relance à chaque modification de `mobile/`, et peut aussi être lancé à la main
(Actions → Applications Android (APK) → Run workflow).

Autre option : ouvrir le dossier `mobile/` dans Android Studio, puis Run (téléphone branché en USB) ou
Build → Build APK(s). Lancez d'abord `python3 web/build.py` si vous avez modifié la page ou les commerçants.

## 2. Installer sur le téléphone

1. Sur le téléphone, ouvrez la page **Releases** du dépôt et téléchargez `SahlPay-Wallet.apk`.
2. Ouvrez le fichier et autorisez l'installation depuis cette source.
3. Si Play Protect affiche un avertissement, choisissez **Installer quand même** : l'application n'est pas
   publiée sur le Play Store.

Chaque build GitHub est signé avec une nouvelle clé de debug : désinstallez l'ancienne version avant
d'installer la nouvelle.

## 3. Relier le téléphone à Kafka

1. Sur le PC : `docker compose up -d --build`, puis vérifiez `curl http://localhost:8000/health`
   (la réponse doit contenir `"kafka": true`).
2. Trouvez l'adresse IPv4 du PC : `ipconfig` (Windows), ligne « Adresse IPv4 » de la carte Wi-Fi,
   par exemple `192.168.1.20`.
3. Le téléphone et le PC doivent être sur le **même Wi-Fi**.
4. Dans l'application : **Profil** → adresse de l'API `192.168.1.20:8000` → **Tester la connexion**.
   La pastille en haut de l'écran passe à « Kafka connecté ».
5. Faites un paiement, puis regardez-le arriver dans Kafka :

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
       --bootstrap-server kafka:9092 --topic transactions --from-beginning | grep TX-APP
   ```

Si le test échoue : autorisez le port 8000 dans le pare-feu Windows (Pare-feu Windows Defender →
Paramètres avancés → Règles de trafic entrant → Nouvelle règle → Port TCP 8000), et vérifiez que le
Wi-Fi n'isole pas les appareils (réseau invité, partage de connexion de certains téléphones).

## SahlPay Console (deuxième application)

Le dossier `console/` contient une deuxième application Android : le tableau de bord web du projet
(`dashboard/index.html`) sur le téléphone. Elle affiche les données du lac (Silver, Gold Delta, graphes)
et le flux Kafka en direct, et permet de publier un paiement test.

1. Au premier lancement, saisissez l'adresse IPv4 du PC (par exemple `192.168.1.20`).
2. L'application teste `http://<IP>:8000/health`, puis ouvre `http://<IP>:8000/dashboard`.
3. L'adresse est mémorisée : aux lancements suivants, la console s'ouvre directement.
4. Le bouton retour ramène à l'écran de connexion pour changer d'adresse.

Le workflow GitHub Actions compile les deux applications et publie `SahlPay-Wallet.apk` et
`SahlPay-Console.apk` dans la même Release. Mêmes conditions réseau que pour le Wallet : même Wi-Fi et
port 8000 autorisé dans le pare-feu Windows.

## Sur iPhone (sans APK)

L'APK est un format Android. Pour l'iPhone, l'API du PC sert aussi l'application elle-même :

1. PC lancé (`docker compose up -d`), iPhone sur le même Wi-Fi.
2. Dans **Safari** sur l'iPhone, ouvrez `http://192.168.1.20:8000` (l'adresse IPv4 du PC).
3. Bouton **Partager** → **Sur l'écran d'accueil** → **Ajouter**.

L'icône SahlPay apparaît sur l'écran d'accueil et l'application s'ouvre en plein écran. L'adresse de l'API
est réglée toute seule, puisque la page vient de l'API : rien à configurer dans Profil. Cela marche aussi
sur n'importe quel téléphone Android ou ordinateur du même réseau.

Une limite : sur iPhone, l'application doit charger sa page depuis le PC. Elle ne s'ouvre donc que sur le
Wi-Fi du PC, alors que l'APK Android fonctionne partout.

## Tester l'API sans téléphone

```bash
curl -X POST http://localhost:8000/transactions -H "Content-Type: application/json" \
  -d '{"type":"P2M","payer_wallet":"W-10042","payee_id":"M-225","device_id":"D-a1b2c3","city":"Casablanca","channel":"APP","amount_mad":86.5}'
```

Sans Kafka, l'API peut tourner en mode démonstration, où les événements sont affichés au lieu d'être
envoyés : `python3 api/server.py --dry-run`.

## Structure

```text
mobile/
├── web/wallet.template.html     interface (HTML, CSS, JavaScript)
├── web/build.py                 injecte les 300 commerçants -> app/src/main/assets/index.html
├── app/src/main/
│   ├── AndroidManifest.xml      Internet, HTTP en réseau local, vibration
│   ├── assets/index.html        page générée, chargée par l'application
│   ├── java/ma/emsi/sahlpay/MainActivity.java   WebView plein écran, bouton retour
│   └── res/                     nom, thème, icône (étoile de zellige)
└── build.gradle, settings.gradle, gradlew       projet Gradle (Android Gradle Plugin 8.7, SDK 34)
```
