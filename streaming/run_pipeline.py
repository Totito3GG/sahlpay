"""
Pipeline SahlPay en continu (Parties 4 et 5) : Bronze, Silver, Gold KPI (Delta), taux de rejet, sessions.

Lancement (dans le conteneur jupyter, en arriere-plan) :
    docker compose exec -d jupyter python producer/producer.py --mode kafka --rate 20 \
        --bootstrap kafka:9092 --merchants data/merchants.json
    docker compose exec -d jupyter python streaming/run_pipeline.py
Suivi :
    docker compose exec jupyter tail -f outputs/pipeline.log      # progression de chaque requete
    docker compose logs -f --no-log-prefix jupyter                # sink console (taux de rejet)
Arret :
    docker compose exec jupyter pkill -f run_pipeline.py

Les checkpoints sont les memes que ceux du notebook partie5 : ne pas lancer les deux en meme temps.
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "notebooks"))
os.environ.setdefault("SAHLPAY_OUT", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "outputs"))

from sahlpay_spark import get_spark                     # noqa: E402
from sahlpay_streaming import progress_summary          # noqa: E402
import sahlpay_pipeline as pl                           # noqa: E402

LOG = os.path.join(os.environ["SAHLPAY_OUT"], "pipeline.log")


def log(msg):
    line = time.strftime("%H:%M:%S ") + msg
    print(line, flush=True)
    with open(LOG, "a") as f:
        f.write(line + "\n")


def main():
    spark = get_spark("SahlPay-Pipeline-Streaming", shuffle_partitions=4, cores_max=2)
    queries = pl.start_all(spark, with_bronze=True)
    log("Requetes demarrees : " + ", ".join(q.name for q in queries))
    try:
        while True:
            time.sleep(60)
            for q in queries:
                if q.exception():
                    log(f"ERREUR {q.name} : {q.exception()}")
                    raise SystemExit(1)
                log(f"{q.name:<12} {progress_summary(q)}")
    except KeyboardInterrupt:
        pass
    finally:
        for q in spark.streams.active:
            q.stop()
        log("Pipeline arrete")


if __name__ == "__main__":
    main()
