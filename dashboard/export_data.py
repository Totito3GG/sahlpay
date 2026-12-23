"""
Export des donnees du lac SahlPay pour l'application web (tableau de bord).

Lit les tables reellement produites par les notebooks et le pipeline :
    silver/transactions_history   Silver du jalon 1 (Partie 3)
    bronze/transactions_raw       Bronze du streaming (Partie 4-5)
    silver/transactions_clean     Silver du streaming (Partie 5)
    gold/kpi_city_10min           Delta Lake : KPI par fenetre de 10 min (Partie 5)
    gold/graph_analysis           cas suspects (Partie 6)
    gold/graph_metrics            metriques par compte (Partie 6)
    gold/graphx/timings           temps GraphX (Partie 6, Scala)
et ecrit tout dans dashboard/data/sahlpay.json, lu par la page dashboard/index.html.

Lancement (stack Docker demarree, apres les notebooks) :
    docker compose exec jupyter python3 dashboard/export_data.py
Une table absente est signalee ("disponible": false) sans faire echouer l'export.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

ICI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(ICI, "..", "notebooks"))

from pyspark.sql import functions as F          # noqa: E402
from sahlpay_spark import get_spark, LAKE, LOCAL  # noqa: E402

OUT = os.environ.get("SAHLPAY_DASHBOARD_OUT", os.path.join(ICI, "data", "sahlpay.json"))
OUTPUTS = os.path.join(ICI, "..", "outputs")
MERCHANTS = os.environ.get("SAHLPAY_MERCHANTS", f"{LAKE}/reference/merchants.json")
TERMINAL = ["COMPLETED", "REJECTED"]

spark = get_spark("SahlPay-Dashboard-Export", cores_max=2)
spark.conf.set("spark.sql.maxPlanStringLength", 20000)
data = {"meta": {"genere_le": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                 "lac": LAKE, "spark": spark.version, "mode": "local" if LOCAL else "cluster"},
        "lac": {}}
debut = time.perf_counter()


def rows(df, limit=None):
    """DataFrame -> liste de dicts JSON (dates en texte, flottants arrondis)."""
    if limit:
        df = df.limit(limit)
    out = []
    for r in df.collect():
        d = {}
        for k, v in r.asDict().items():
            if isinstance(v, datetime):
                v = v.strftime("%Y-%m-%dT%H:%M:%SZ")
            elif isinstance(v, float):
                v = round(v, 4)
            elif isinstance(v, list):
                v = [str(x) for x in v]
            d[k] = v
        out.append(d)
    return out


def section(nom):
    """Decorateur : une section qui echoue est notee indisponible, l'export continue."""
    def wrap(fn):
        try:
            res = fn()
            data[nom] = res
            print(f"[ok] {nom}")
        except Exception as e:                    # table absente, pipeline pas encore lance...
            data[nom] = {"disponible": False, "raison": str(e).splitlines()[0][:200]}
            print(f"[--] {nom} : {data[nom]['raison']}")
        return fn
    return wrap


def compter(chemin, fmt):
    try:
        if fmt == "delta":
            return spark.read.format("delta").load(chemin).count()
        return getattr(spark.read, fmt)(chemin).count()
    except Exception:
        return None


# ------------------------------------------------------------------ couches du lac
for cle, chemin, fmt in [("bronze_history", f"{LAKE}/bronze/history/transactions_history.jsonl", "json"),
                         ("silver_history", f"{LAKE}/silver/transactions_history", "parquet"),
                         ("bronze_stream", f"{LAKE}/bronze/transactions_raw", "json"),
                         ("silver_stream", f"{LAKE}/silver/transactions_clean", "parquet"),
                         ("gold_kpi_city_10min", f"{LAKE}/gold/kpi_city_10min", "delta"),
                         ("gold_graph_analysis", f"{LAKE}/gold/graph_analysis", "parquet"),
                         ("gold_graph_metrics", f"{LAKE}/gold/graph_metrics", "parquet")]:
    data["lac"][cle] = compter(chemin, fmt)
print("[ok] lac", data["lac"])

silver = spark.read.parquet(f"{LAKE}/silver/transactions_history").cache()
merchants = spark.read.json(MERCHANTS).cache()


# ------------------------------------------------------------------ Silver du jalon 1
@section("apercu")
def _():
    tx = silver.groupBy("tx_id").agg(F.max(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("ok"),
                                     F.max(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("ko"))
    t = tx.agg(F.count("*").alias("n"), F.sum("ok").alias("ok"), F.sum("ko").alias("ko")).first()
    c = silver.filter(F.col("status") == "COMPLETED").agg(
        F.sum("amount_mad").alias("montant"), F.avg("amount_mad").alias("moyen"),
        F.expr("percentile_approx(amount_mad, 0.5)").alias("median")).first()
    p = silver.agg(F.min("event_time").alias("debut"), F.max("event_time").alias("fin"),
                   F.countDistinct("payer_wallet").alias("comptes"),
                   F.countDistinct("device_id").alias("appareils")).first()
    return {"evenements": silver.count(), "transactions": t.n, "completed": t.ok, "rejected": t.ko,
            "taux_rejet": round(t.ko / max(t.ok + t.ko, 1), 4),
            "montant_total_mad": round(c.montant, 2), "ticket_moyen_mad": round(c.moyen, 2),
            "ticket_median_mad": round(c.median, 2),
            "comptes_payeurs": p.comptes, "appareils": p.appareils, "commercants": merchants.count(),
            "debut": p.debut.strftime("%Y-%m-%dT%H:%M:%SZ"), "fin": p.fin.strftime("%Y-%m-%dT%H:%M:%SZ")}


@section("statuts")
def _():
    return rows(silver.groupBy("status").count().orderBy(F.desc("count")))


@section("villes")
def _():
    t = silver.filter(F.col("status").isin(*TERMINAL))
    return rows(t.groupBy("city").agg(
        F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("completed"),
        F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected"),
        F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad")).otherwise(0.0)), 2)
         .alias("montant_total_mad"))
        .withColumn("ticket_moyen_mad", F.round(F.col("montant_total_mad") / F.col("completed"), 2))
        .withColumn("taux_rejet", F.round(F.col("rejected") / (F.col("completed") + F.col("rejected")), 4))
        .orderBy(F.desc("montant_total_mad")))


@section("serie_temporelle")
def _():
    c = silver.filter(F.col("status").isin(*TERMINAL))
    duree = (silver.agg(F.max("event_time").cast("long") - F.min("event_time").cast("long")).first()[0]) or 0
    pas = "1 hour" if duree > 2 * 86400 else ("10 minutes" if duree > 4 * 3600 else "1 minute")
    serie = (c.groupBy(F.window("event_time", pas).alias("w"))
              .agg(F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("completed"),
                   F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected"),
                   F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad")).otherwise(0.0)), 2)
                    .alias("montant_mad"))
              .select(F.col("w.start").alias("t"), "completed", "rejected", "montant_mad").orderBy("t"))
    return {"pas": pas, "points": rows(serie)}


@section("canaux")
def _():
    c = silver.filter(F.col("status") == "COMPLETED")
    return {"canal": rows(c.groupBy("channel").agg(F.count("*").alias("n"),
                                                   F.round(F.sum("amount_mad"), 2).alias("montant_mad"))
                           .orderBy(F.desc("n"))),
            "type": rows(c.groupBy("type").agg(F.count("*").alias("n"),
                                               F.round(F.sum("amount_mad"), 2).alias("montant_mad"))
                          .orderBy(F.desc("n"))),
            "tranche": rows(c.groupBy("amount_band").count().orderBy("amount_band"))}


@section("categories")
def _():
    p2m = silver.filter((F.col("status") == "COMPLETED") & (F.col("type") == "P2M"))
    j = p2m.join(merchants.select("merchant_id", "category", "name"), p2m.payee_id == F.col("merchant_id"))
    return {"categorie_ville": rows(j.groupBy("category", "city")
                                     .agg(F.count("*").alias("n"), F.round(F.sum("amount_mad"), 2).alias("montant_mad"))),
            "top_commercants": rows(j.groupBy("merchant_id", "name", "category")
                                     .agg(F.count("*").alias("n"), F.round(F.sum("amount_mad"), 2).alias("montant_mad"))
                                     .orderBy(F.desc("montant_mad")), 10)}


@section("transactions_recentes")
def _():
    return rows(silver.filter(F.col("status").isin(*TERMINAL))
                .select("tx_id", "type", "payer_wallet", "payee_id", "city", "channel", "status",
                        "amount_mad", "event_time").orderBy(F.desc("event_time")), 25)


# ------------------------------------------------------------------ streaming (Parties 4-5)
@section("gold_kpi")
def _():
    kpi = spark.read.format("delta").load(f"{LAKE}/gold/kpi_city_10min")
    hist = spark.sql(f"DESCRIBE HISTORY delta.`{LAKE}/gold/kpi_city_10min`")
    return {"lignes": rows(kpi.select("window_start", "window_end", "city", "nb_transactions", "nb_completed",
                                      "nb_rejected", "montant_total_mad", "updated_at")
                           .orderBy(F.desc("window_start"), F.desc("montant_total_mad")), 300),
            "versions": rows(hist.select("version", "timestamp", "operation",
                                         F.col("operationMetrics").getItem("numTargetRowsUpdated").alias("maj"),
                                         F.col("operationMetrics").getItem("numTargetRowsInserted").alias("ajouts"))
                             .orderBy(F.desc("version")), 15)}


@section("streaming")
def _():
    s = spark.read.parquet(f"{LAKE}/silver/transactions_clean")
    return {"silver_lignes": s.count(),
            "statuts": rows(s.groupBy("status").count().orderBy(F.desc("count"))),
            "debut": s.agg(F.min("event_time")).first()[0].strftime("%Y-%m-%dT%H:%M:%SZ"),
            "fin": s.agg(F.max("event_time")).first()[0].strftime("%Y-%m-%dT%H:%M:%SZ")}


# ------------------------------------------------------------------ graphes (Partie 6)
@section("graphe")
def _():
    a = spark.read.parquet(f"{LAKE}/gold/graph_analysis")
    m = spark.read.parquet(f"{LAKE}/gold/graph_metrics")
    res = {"cas_suspects": rows(a.select("anomaly_type", "entity_id", "indicateur", "valeur", "seuil", "motif")
                                .orderBy("anomaly_type", F.desc("valeur"))),
           "seuils": json.loads(a.select("seuils").first()[0]),
           "top_pagerank": rows(m.select("id", "city", "pagerank", "inDegree", "outDegree",
                                         "nb_virements_recus", "nb_appareils", "anomalies")
                                .orderBy(F.desc("pagerank")), 12),
           "comptes": m.count(),
           "composantes": m.select("component").distinct().count(),
           "plus_grande_composante": m.agg(F.max("taille_composante_transferts")).first()[0]}
    try:
        v = spark.read.parquet(f"{LAKE}/silver/graph/vertices")
        e = spark.read.parquet(f"{LAKE}/silver/graph/edges")
        res["sommets"] = rows(v.groupBy("type").count().orderBy("type"))
        res["aretes"] = rows(e.groupBy("relationship").agg(F.count("*").alias("count"),
                                                           F.sum("nb_tx").alias("transactions"))
                             .orderBy("relationship"))
    except Exception:
        pass
    try:
        t = spark.read.parquet(f"{LAKE}/gold/graphx/timings")
        res["temps_graphx"] = {r.etape: round(r.secondes, 3) for r in t.collect()}
    except Exception:
        pass
    return res


# ------------------------------------------------------------------ fichiers produits par les notebooks
fichiers = {}
for nom in ["temps_partie2.json", "temps_partie3.json", "temps_partie6.json", "partie6_comparaison_temps.csv",
            "partie6_evaluation.csv", "partie6_sensibilite_seuils.csv", "partie6_tableau_de_bord.json"]:
    p = os.path.join(OUTPUTS, nom)
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            fichiers[nom] = json.load(f) if nom.endswith(".json") else f.read()
data["fichiers_outputs"] = fichiers

data["meta"]["duree_export_s"] = round(time.perf_counter() - debut, 1)
os.makedirs(os.path.dirname(OUT), exist_ok=True)
with open(OUT, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, indent=1)
print(f"Ecrit : {OUT} ({os.path.getsize(OUT) // 1024} Kio) en {data['meta']['duree_export_s']} s")
spark.stop()
