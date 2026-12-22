"""
Pipeline de production SahlPay (Parties 4 et 5) : Kafka -> Bronze -> Silver -> Gold.

Chaque requete Structured Streaming a son propre checkpoint dans lake/checkpoints/<nom>.
Relancer une requete avec le meme checkpoint la fait reprendre exactement au dernier offset traite.

  bronze          JSON bruts (value Kafka + partition/offset)          lake/bronze/transactions_raw/
  silver          dedoublonne, enrichi (merchants, amount_band)        lake/silver/transactions_clean/  (city, date)
  gold_kpi        tumbling 10 min par ville, MERGE dans une table Delta lake/gold/kpi_city_10min/
  reject_rate     sliding 10 min / 5 min : taux de rejet par ville     memoire (+ console)
  sessions        session_window 5 min par device_id                   lake/gold/device_sessions/

Utilisation : notebooks partie4/partie5, ou en continu avec streaming/run_pipeline.py.
"""
from pyspark.sql import functions as F

from sahlpay_streaming import (BRONZE_RAW, SILVER_CLEAN, GOLD_KPI, GOLD_SESSIONS, CHECKPOINTS,
                               read_source, parse, amount_band, load_merchants)

WATERMARK = "10 minutes"
TERMINAL = ["COMPLETED", "REJECTED"]       # chaque transaction se termine par exactement un de ces statuts


def ck(name):
    return f"{CHECKPOINTS}/{name}"


# ------------------------------------------------------------------ Bronze (Partie 4)
def start_bronze(spark, trigger="10 seconds"):
    """Flux brut, sans transformation : ce qui a ete lu dans Kafka, avec sa position (partition, offset)."""
    raw = read_source(spark, group_prefix="sahlpay-bronze")
    bronze = raw.select(F.col("key").cast("string").alias("key"),
                        F.col("value").cast("string").alias("value"),
                        "topic", "partition", "offset", F.col("timestamp").alias("kafka_time"),
                        F.to_date("timestamp").alias("ingest_date"))
    return (bronze.writeStream
            .queryName("bronze")
            .format("json")
            .partitionBy("ingest_date")
            .option("path", BRONZE_RAW)
            .option("checkpointLocation", ck("bronze"))
            .outputMode("append")
            .trigger(processingTime=trigger)
            .start())


# ------------------------------------------------------------------ flux nettoye (Partie 5, etapes 1 et 2)
def clean_stream(spark, group_prefix="sahlpay-silver"):
    merchants = (load_merchants(spark)
                 .select(F.col("merchant_id"), F.col("name").alias("merchant_name"), "category"))
    tx = parse(read_source(spark, group_prefix=group_prefix))
    return (tx
            # 1. nettoyage : JSON illisible (from_json -> null), identifiants ou montant invalides
            .filter(F.col("tx_id").isNotNull() & F.col("status").isNotNull() & F.col("city").isNotNull()
                    & F.col("event_time").isNotNull() & F.col("amount_mad").isNotNull()
                    & (F.col("amount_mad") > 0))
            # 2. dedoublonnage combine au watermark : event_time fait partie de la cle, donc l'etat
            #    d'une cle est supprime des que le watermark depasse son event_time (etat borne).
            #    Les doublons du producteur sont des copies exactes : meme tx_id, status ET event_time.
            .withWatermark("event_time", WATERMARK)
            .dropDuplicates(["tx_id", "status", "event_time"])
            # 3. enrichissement : jointure stream-static avec le referentiel (P2P -> pas de commercant)
            .join(F.broadcast(merchants), F.col("payee_id") == F.col("merchant_id"), "left")
            .drop("merchant_id")
            .withColumn("amount_band", amount_band(F.col("amount_mad")))
            .withColumn("date", F.to_date("event_time")))


def start_silver(spark, trigger="30 seconds"):
    silver = clean_stream(spark).drop("raw_json")
    return (silver.writeStream
            .queryName("silver")
            .format("parquet")
            .partitionBy("city", "date")
            .option("path", SILVER_CLEAN)
            .option("checkpointLocation", ck("silver"))
            .outputMode("append")
            .trigger(processingTime=trigger)
            .start())


# ------------------------------------------------------------------ Gold : tumbling 10 min -> Delta (MERGE)
def kpi_tumbling(clean):
    t = clean.filter(F.col("status").isin(*TERMINAL))
    return (t.groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
             .agg(F.count("*").alias("nb_transactions"),
                  F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("nb_completed"),
                  F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("nb_rejected"),
                  F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad")).otherwise(0.0)), 2)
                   .alias("montant_total_mad"))
             .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "city",
                     "nb_transactions", "nb_completed", "nb_rejected", "montant_total_mad",
                     F.current_timestamp().alias("updated_at")))


def _merge_into_delta(path):
    """foreachBatch : MERGE (upsert) des fenetres mises a jour dans la table Delta.

    En outputMode update, chaque micro-batch contient les fenetres qui ont change, avec leur valeur
    complete (l'etat est dans le checkpoint). Rejouer un batch apres une panne redonne les memes lignes :
    le MERGE est idempotent sur la cle (window_start, city), donc pas de doublon dans la table Gold.
    """
    def merge(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        session = batch_df.sparkSession
        jvm = session.sparkContext._jvm
        log = jvm.org.apache.hadoop.fs.Path(path + "/_delta_log")
        fs = log.getFileSystem(session.sparkContext._jsc.hadoopConfiguration())
        if not fs.exists(log):
            batch_df.write.format("delta").mode("append").save(path)          # creation de la table
            return
        batch_df.createOrReplaceTempView("kpi_batch")
        session.sql(f"""
            MERGE INTO delta.`{path}` AS t
            USING kpi_batch AS s
            ON t.window_start = s.window_start AND t.city = s.city
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    return merge


def start_gold_kpi(spark, trigger="30 seconds", mode="merge"):
    kpi = kpi_tumbling(clean_stream(spark, group_prefix="sahlpay-gold"))
    if mode == "append":
        # Variante sans MERGE : sink Delta natif. Une fenetre n'est ecrite qu'une fois fermee,
        # c'est-a-dire quand le watermark depasse sa fin (jusqu'a 20 minutes d'attente).
        return (kpi.writeStream.queryName("gold_kpi").format("delta")
                .option("path", GOLD_KPI).option("checkpointLocation", ck("gold_kpi_append"))
                .outputMode("append").trigger(processingTime=trigger).start())
    return (kpi.writeStream
            .queryName("gold_kpi")
            .foreachBatch(_merge_into_delta(GOLD_KPI))
            .option("checkpointLocation", ck("gold_kpi"))
            .outputMode("update")
            .trigger(processingTime=trigger)
            .start())


# ------------------------------------------------------------------ sliding 10 min / 5 min : taux de rejet
def reject_rate(clean):
    t = clean.filter(F.col("status").isin(*TERMINAL))
    return (t.groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
             .agg(F.count("*").alias("nb_transactions"),
                  F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("nb_rejected"))
             .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "city",
                     "nb_transactions", "nb_rejected",
                     F.round(F.col("nb_rejected") / F.col("nb_transactions"), 4).alias("taux_rejet")))


def start_reject_rate(spark, trigger="30 seconds", sink="memory"):
    q = (reject_rate(clean_stream(spark, group_prefix="sahlpay-reject")).writeStream
         .queryName("reject_rate")
         .option("checkpointLocation", ck(f"reject_rate_{sink}"))
         .outputMode("update")
         .trigger(processingTime=trigger))
    if sink == "console":
        q = q.format("console").option("truncate", False).option("numRows", 30)
    else:
        q = q.format(sink)
    return q.start()


# ------------------------------------------------------------------ session window par appareil
def device_sessions(clean):
    t = clean.filter(F.col("status").isin(*TERMINAL))
    return (t.groupBy(F.session_window("event_time", "5 minutes").alias("s"), "device_id")
             .agg(F.count("*").alias("nb_transactions"),
                  F.size(F.collect_set("payer_wallet")).alias("nb_comptes"),
                  F.min("event_time").alias("premiere_tx"),
                  F.max("event_time").alias("derniere_tx"),
                  F.round(F.sum("amount_mad"), 2).alias("montant_total_mad"))
             .select(F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
                     "device_id", "nb_transactions", "nb_comptes",
                     (F.col("derniere_tx").cast("long") - F.col("premiere_tx").cast("long")).alias("duree_s"),
                     "montant_total_mad"))


def start_sessions(spark, trigger="30 seconds"):
    # session_window : seul le mode append est accepte ; une session est ecrite quand elle est fermee
    # (5 min sans transaction sur l'appareil) ET que le watermark a depasse sa fin.
    return (device_sessions(clean_stream(spark, group_prefix="sahlpay-sessions")).writeStream
            .queryName("sessions")
            .format("parquet")
            .option("path", GOLD_SESSIONS)
            .option("checkpointLocation", ck("sessions"))
            .outputMode("append")
            .trigger(processingTime=trigger)
            .start())


def start_all(spark, with_bronze=True):
    queries = []
    if with_bronze:
        queries.append(start_bronze(spark))
    queries += [start_silver(spark), start_gold_kpi(spark), start_reject_rate(spark, sink="console"),
                start_sessions(spark)]
    return queries
