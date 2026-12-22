"""
Outils communs du jalon 2 (Parties 4 et 5) : lecture du topic Kafka, schema des transactions,
chemins du lac, lancement du producteur et lecture des offsets du checkpoint.

Dans Docker : source Kafka (kafka:9092, topic transactions), lac dans MinIO (s3a://lake).
En local (SAHLPAY_LOCAL=1, tests sans Kafka) : la source est un dossier de fichiers JSON
(une transaction par ligne), lu avec readStream.text ; le reste du pipeline est identique.
"""
import json
import os
import subprocess
import sys
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

from sahlpay_spark import LAKE, LOCAL

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
LOCAL_SOURCE = os.environ.get("SAHLPAY_LOCAL_SOURCE", os.path.abspath("stream_in"))

# ------------------------------------------------------------------ chemins du lac (section 2.2 du sujet)
BRONZE_RAW = f"{LAKE}/bronze/transactions_raw"           # JSON bruts tels que lus dans Kafka
SILVER_CLEAN = f"{LAKE}/silver/transactions_clean"       # Parquet nettoye + enrichi, par city et date
GOLD_KPI = f"{LAKE}/gold/kpi_city_10min"                 # Delta Lake : KPI tumbling 10 min
GOLD_REJECT = f"{LAKE}/gold/reject_rate_city"            # Parquet : taux de rejet (sliding)
GOLD_SESSIONS = f"{LAKE}/gold/device_sessions"           # Parquet : sessions par appareil
CHECKPOINTS = f"{LAKE}/checkpoints"
MERCHANTS = f"{LAKE}/reference/merchants.json"

# ------------------------------------------------------------------ schemas (identiques a la Partie 3)
TX_SCHEMA = StructType([
    StructField("tx_id",        StringType(),    True),
    StructField("type",         StringType(),    True),
    StructField("payer_wallet", StringType(),    True),
    StructField("payee_id",     StringType(),    True),
    StructField("device_id",    StringType(),    True),
    StructField("city",         StringType(),    True),
    StructField("channel",      StringType(),    True),
    StructField("status",       StringType(),    True),
    StructField("amount_mad",   DoubleType(),    True),
    StructField("event_time",   TimestampType(), True),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("name",        StringType(), True),
    StructField("city",        StringType(), True),
    StructField("category",    StringType(), True),
    StructField("latitude",    DoubleType(), True),
    StructField("longitude",   DoubleType(), True),
])

JSON_OPTIONS = {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss[.SSS]XXX"}


def amount_band(col):
    """Version sans UDF (when/otherwise) retenue en Partie 3 : reste dans la JVM, optimisee par Catalyst."""
    return (F.when(col < 50, "micro")
             .when(col <= 2000, "standard")
             .when(col.isNotNull(), "eleve"))


def read_source(spark, starting_offsets="earliest", max_offsets_per_trigger=None, group_prefix="sahlpay"):
    """Flux brut du topic Kafka : colonnes key, value, topic, partition, offset, timestamp (Kafka)."""
    if LOCAL:
        os.makedirs(LOCAL_SOURCE, exist_ok=True)
        return (spark.readStream.option("maxFilesPerTrigger", 1).text(LOCAL_SOURCE)
                .select(F.lit(None).cast("string").alias("key"), F.col("value"),
                        F.lit(TOPIC).alias("topic"), F.lit(0).alias("partition"),
                        F.lit(None).cast("long").alias("offset"),
                        F.current_timestamp().alias("timestamp")))
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", TOPIC)
              # earliest : au tout premier demarrage seulement. Ensuite la position vient du checkpoint.
              .option("startingOffsets", starting_offsets)
              # prefixe du consumer group (visible avec kafka-consumer-groups.sh --list)
              .option("groupIdPrefix", group_prefix))
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets_per_trigger)
    return reader.load()


def parse(raw_df):
    """value (octets JSON) -> colonnes typees avec from_json et le schema de la Partie 3."""
    return (raw_df
            .select(F.col("key").cast("string").alias("kafka_key"),
                    F.col("value").cast("string").alias("raw_json"),
                    "topic", "partition", "offset",
                    F.col("timestamp").alias("kafka_time"))
            .withColumn("tx", F.from_json("raw_json", TX_SCHEMA, JSON_OPTIONS))
            .select("tx.*", "kafka_time", "partition", "offset", "raw_json"))


def load_merchants(spark):
    return spark.read.schema(MERCHANT_SCHEMA).json(MERCHANTS)


# ------------------------------------------------------------------ producteur (lance depuis le notebook)
PRODUCER_LOG = os.path.abspath(os.environ.get("SAHLPAY_OUT", "../outputs") + "/producer.log")
_producer = {"proc": None}


def start_producer(rate=20, extra_args=None):
    """Lance producer.py --mode kafka en arriere-plan (equivaut a le lancer dans un terminal)."""
    if _producer["proc"] is not None and _producer["proc"].poll() is None:
        print("Le producteur tourne deja (pid", _producer["proc"].pid, ")")
        return _producer["proc"]
    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(here)
    cmd = [sys.executable, "-u", os.path.join(root, "producer", "producer.py"), "--mode", "kafka",
           "--rate", str(rate), "--bootstrap", KAFKA_BOOTSTRAP, "--topic", TOPIC,
           "--merchants", os.path.join(root, "data", "merchants.json")] + (extra_args or [])
    os.makedirs(os.path.dirname(PRODUCER_LOG), exist_ok=True)
    log = open(PRODUCER_LOG, "a")
    _producer["proc"] = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
    print("Producteur lance (pid", _producer["proc"].pid, ") :", " ".join(cmd[2:]))
    print("Journal :", PRODUCER_LOG)
    return _producer["proc"]


def stop_producer():
    p = _producer["proc"]
    if p is None or p.poll() is not None:
        print("Aucun producteur lance depuis ce notebook.")
        return
    p.terminate()
    p.wait(timeout=15)
    print("Producteur arrete.")


def send_event(event):
    """Publie un evenement a la main dans le topic (utilise pour la demonstration du watermark)."""
    from kafka import KafkaProducer
    prod = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP,
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                         key_serializer=lambda k: k.encode("utf-8"))
    prod.send(TOPIC, key=event["tx_id"], value=event)
    prod.flush()
    prod.close()


def kafka_end_offsets():
    """Dernier offset de chaque partition du topic (= nombre total de messages par partition)."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    parts = [TopicPartition(TOPIC, p) for p in sorted(c.partitions_for_topic(TOPIC))]
    ends = c.end_offsets(parts)
    c.close()
    return {str(tp.partition): off for tp, off in ends.items()}


# ------------------------------------------------------------------ lecture d'un checkpoint
def _fs(spark, path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p, p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def read_text(spark, path):
    p, fs = _fs(spark, path)
    stream = fs.open(p)
    reader = spark.sparkContext._jvm.java.io.BufferedReader(
        spark.sparkContext._jvm.java.io.InputStreamReader(stream, "UTF-8"))
    lines = []
    line = reader.readLine()
    while line is not None:
        lines.append(line)
        line = reader.readLine()
    reader.close()
    return lines


def checkpoint_batches(spark, checkpoint, sub="offsets"):
    """Numeros des micro-batches presents dans checkpoint/offsets (ou commits)."""
    p, fs = _fs(spark, f"{checkpoint}/{sub}")
    if not fs.exists(p):
        return []
    ids = []
    for st in fs.listStatus(p):
        name = st.getPath().getName()
        if name.isdigit():
            ids.append(int(name))
    return sorted(ids)


def checkpoint_offsets(spark, checkpoint, batch_id=None):
    """Offsets Kafka enregistres pour un micro-batch : {"transactions": {"0": n0, "1": n1, "2": n2}}.

    Fichier checkpoint/offsets/<batchId> : ligne 1 = version, ligne 2 = metadonnees (watermark...),
    ligne 3 = offsets de fin du batch pour chaque source.
    """
    ids = checkpoint_batches(spark, checkpoint)
    if not ids:
        return None, None, None
    b = ids[-1] if batch_id is None else batch_id
    lines = read_text(spark, f"{checkpoint}/offsets/{b}")
    meta = json.loads(lines[1])
    offsets = json.loads(lines[2]) if lines[2].startswith("{") else lines[2]
    return b, meta, offsets


def print_checkpoint(spark, checkpoint, last=3):
    """Affiche le contenu des derniers fichiers offsets/ et commits/ d'un checkpoint."""
    offs = checkpoint_batches(spark, checkpoint, "offsets")
    coms = checkpoint_batches(spark, checkpoint, "commits")
    print(f"{checkpoint}")
    print(f"  offsets/ : {len(offs)} fichiers (batches {offs[:1]}..{offs[-1:]})")
    print(f"  commits/ : {len(coms)} fichiers (batches {coms[:1]}..{coms[-1:]})")
    for b in offs[-last:]:
        lines = read_text(spark, f"{checkpoint}/offsets/{b}")
        print(f"  --- offsets/{b} {'(commite)' if b in coms else '(PAS encore commite)'}")
        for line in lines:
            print("     ", line[:220])


def wait_batches(query, n=2, timeout=180):
    """Attend que la requete ait termine n micro-batches de plus (avec des donnees ou non)."""
    start_id = query.lastProgress["batchId"] if query.lastProgress else -1
    t0 = time.time()
    while time.time() - t0 < timeout:
        lp = query.lastProgress
        if lp and lp["batchId"] >= start_id + n:
            return lp
        if query.exception():
            raise query.exception()
        time.sleep(2)
    return query.lastProgress


def progress_summary(query):
    """Resume lisible du dernier micro-batch d'une requete (debit, latence, watermark, etat)."""
    lp = query.lastProgress
    if not lp:
        return "aucun micro-batch termine"
    ev = lp.get("eventTime", {})
    st = lp.get("stateOperators", [])
    dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in st)
    rows = sum(s.get("numRowsTotal", 0) for s in st)
    return (f"batch {lp['batchId']} | lignes {lp['numInputRows']} | "
            f"{lp.get('inputRowsPerSecond', 0):.1f} l/s en entree, {lp.get('processedRowsPerSecond', 0):.1f} l/s traitees | "
            f"duree {lp['durationMs'].get('triggerExecution', 0)} ms | watermark {ev.get('watermark', '-')} | "
            f"etat {rows} lignes, {dropped} lignes rejetees par le watermark")
