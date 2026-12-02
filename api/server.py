"""
API passerelle SahlPay : application mobile -> Kafka.

L'application Android envoie un paiement (POST /transactions). L'API le transforme en
evenements au format du producer.py (cahier des charges, section 2.1) et les publie dans
le topic Kafka "transactions", exactement comme le generateur :

    INITIATED -> AUTHORIZED -> COMPLETED      (ou INITIATED -> REJECTED)

Seule la bibliotheque standard de Python et kafka-python sont utilisees (deja presentes
dans l'image sahlpay-spark).

Routes :
    GET  /               l'application elle-meme (pour iPhone : Safari -> Ajouter a l'ecran d'accueil)
    GET  /health         etat de l'API et de la connexion a Kafka
    POST /transactions   corps JSON : type, payer_wallet, payee_id, device_id, city,
                         channel, amount_mad, client_time (optionnel)

Lancement : service "api" du docker-compose (port 8000).
Test sans Kafka : python3 server.py --dry-run   (les evenements sont affiches, pas envoyes)
"""
import argparse
import json
import os
import random
import re
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
_here = os.path.dirname(os.path.abspath(__file__))
MOBILE_DIR = os.environ.get("MOBILE_DIR", os.path.join(_here, "..", "mobile"))
PAGE = os.path.join(MOBILE_DIR, "app", "src", "main", "assets", "index.html")
ICON = os.path.join(MOBILE_DIR, "web", "apple-touch-icon.png")
MANIFEST = {"name": "SahlPay Wallet", "short_name": "SahlPay", "start_url": "/", "display": "standalone",
            "background_color": "#f2f3f5", "theme_color": "#f2f3f5",
            "icons": [{"src": "/apple-touch-icon.png", "sizes": "180x180", "type": "image/png"}]}

CITIES = {"Casablanca", "Rabat", "Marrakech", "Fes", "Tanger", "Agadir", "Meknes", "Oujda", "Kenitra", "Tetouan"}
CHANNELS = {"APP", "QR", "USSD"}
WALLET_RE = re.compile(r"^W-\d{5}$")
MERCHANT_RE = re.compile(r"^M-\d{3}$")
DEVICE_RE = re.compile(r"^D-[0-9a-z]{6}$")
PLAFOND = {"P2M": 15000.0, "P2P": 20000.0}   # au-dela : REJECTED (memes bornes que le generateur)


def fmt(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


class Bus:
    """Connexion a Kafka, ouverte au premier envoi et rouverte si elle tombe."""

    def __init__(self, dry_run):
        self.dry_run = dry_run
        self.producer = None
        self.lock = threading.Lock()
        self.sent = 0

    def _connect(self):
        from kafka import KafkaProducer
        self.producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",
            request_timeout_ms=8000,
            max_block_ms=8000,
        )

    def connected(self):
        if self.dry_run:
            return True
        with self.lock:
            try:
                if self.producer is None:
                    self._connect()
                return bool(self.producer.bootstrap_connected())
            except Exception:
                self.producer = None
                return False

    def publish(self, events):
        if self.dry_run:
            for e in events:
                print("[dry-run]", json.dumps(e, ensure_ascii=False), flush=True)
            self.sent += len(events)
            return
        with self.lock:
            if self.producer is None:
                self._connect()
            try:
                for e in events:
                    self.producer.send(TOPIC, key=e["tx_id"], value=e)
                self.producer.flush(timeout=8)
            except Exception:
                self.producer = None
                raise
            self.sent += len(events)


def build_events(body):
    """Valide la demande de l'application et fabrique les evenements du cycle de vie."""
    kind = body.get("type")
    if kind not in ("P2M", "P2P"):
        raise ValueError("type doit valoir P2M ou P2P")
    payer = str(body.get("payer_wallet", ""))
    payee = str(body.get("payee_id", ""))
    device = str(body.get("device_id", ""))
    city = body.get("city")
    channel = body.get("channel", "APP")
    if not WALLET_RE.match(payer):
        raise ValueError("payer_wallet invalide (format W-12345)")
    if kind == "P2M" and not MERCHANT_RE.match(payee):
        raise ValueError("payee_id invalide pour un paiement commercant (format M-123)")
    if kind == "P2P" and (not WALLET_RE.match(payee) or payee == payer):
        raise ValueError("payee_id invalide pour un transfert (format W-12345, different du payeur)")
    if not DEVICE_RE.match(device):
        raise ValueError("device_id invalide (format D-1a2b3c)")
    if city not in CITIES:
        raise ValueError("city inconnue")
    if channel not in CHANNELS:
        raise ValueError("channel doit valoir APP, QR ou USSD")
    try:
        amount = round(float(body.get("amount_mad")), 2)
    except (TypeError, ValueError):
        raise ValueError("amount_mad doit etre un nombre")
    if amount <= 0:
        raise ValueError("amount_mad doit etre positif")

    # Heure de l'action sur le telephone. Un paiement fait hors ligne puis envoye plus tard
    # garde son heure d'origine : c'est un evenement en retard, comme dans le generateur.
    now = datetime.now(timezone.utc)
    start = now
    if body.get("client_time"):
        try:
            t = datetime.strptime(body["client_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            if now - timedelta(days=2) <= t <= now + timedelta(minutes=2):
                start = t
        except ValueError:
            pass

    tx_id = "TX-APP" + uuid.uuid4().hex[:8].upper()
    base = {"tx_id": tx_id, "type": kind, "payer_wallet": payer, "payee_id": payee,
            "device_id": device, "city": city, "channel": channel, "amount_mad": amount}
    statuses = ["INITIATED", "REJECTED"] if amount > PLAFOND[kind] else ["INITIATED", "AUTHORIZED", "COMPLETED"]
    events, t = [], start
    for st in statuses:
        t = t + timedelta(milliseconds=random.randint(200, 1200))
        events.append(dict(base, status=st, event_time=fmt(t)))
    return events


class Handler(BaseHTTPRequestHandler):
    bus = None
    server_version = "SahlPayAPI/1.0"

    def _send(self, code, payload):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")   # l'app charge sa page depuis file://
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Max-Age", "86400")
        self.end_headers()

    def _file(self, path, ctype, transform=None):
        try:
            with open(path, "rb") as f:
                data = f.read()
        except OSError:
            return self._send(404, {"error": "fichier absent : lancez python3 mobile/web/build.py"})
        if transform:
            data = transform(data)
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        route = self.path.split("?")[0]
        if route in ("/", "/index.html"):
            # La page sait alors que l'API est a la meme adresse (pas de configuration sur l'iPhone)
            return self._file(PAGE, "text/html; charset=utf-8",
                              lambda b: b.replace(b"const SERVED=false;", b"const SERVED=true;", 1))
        if route == "/apple-touch-icon.png":
            return self._file(ICON, "image/png")
        if route == "/manifest.webmanifest":
            return self._send(200, MANIFEST)
        if route.rstrip("/") == "/health":
            ok = self.bus.connected()
            self._send(200, {"ok": True, "kafka": ok, "bootstrap": BOOTSTRAP, "topic": TOPIC,
                             "events_sent": self.bus.sent, "dry_run": self.bus.dry_run})
        else:
            self._send(404, {"error": "route inconnue"})

    def do_POST(self):
        if self.path.rstrip("/") != "/transactions":
            return self._send(404, {"error": "route inconnue"})
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length > 10000:
                return self._send(413, {"error": "corps trop grand"})
            body = json.loads(self.rfile.read(length) or b"{}")
            events = build_events(body)
        except ValueError as e:
            return self._send(400, {"error": str(e)})
        try:
            self.bus.publish(events)
        except Exception as e:
            return self._send(503, {"error": f"Kafka indisponible : {e.__class__.__name__}"})
        last = events[-1]
        self._send(201, {"tx_id": last["tx_id"], "status": last["status"], "events": events})

    def log_message(self, fmt_, *args):
        sys.stdout.write("%s %s\n" % (self.address_string(), fmt_ % args))
        sys.stdout.flush()


def main():
    p = argparse.ArgumentParser(description="API passerelle SahlPay -> Kafka")
    p.add_argument("--port", type=int, default=int(os.environ.get("API_PORT", "8000")))
    p.add_argument("--dry-run", action="store_true", help="affiche les evenements au lieu de les envoyer")
    args = p.parse_args()
    Handler.bus = Bus(args.dry_run)
    srv = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    mode = "dry-run (sans Kafka)" if args.dry_run else f"Kafka {BOOTSTRAP}, topic {TOPIC}"
    print(f"API SahlPay sur le port {args.port} : {mode}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
