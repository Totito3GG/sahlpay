"""Construit la page de l'application : injecte les 300 commercants de data/merchants.json
dans wallet.template.html et ecrit app/src/main/assets/index.html.
Usage (depuis mobile/) : python3 web/build.py"""
import json, os
here = os.path.dirname(os.path.abspath(__file__))
root = os.path.dirname(os.path.dirname(here))
with open(os.path.join(root, "data", "merchants.json"), encoding="utf-8") as f:
    ms = [json.loads(l) for l in f if l.strip()]
rows = [[m["merchant_id"], m["name"], m["city"], m["category"]] for m in ms]
html = open(os.path.join(here, "wallet.template.html"), encoding="utf-8").read()
html = html.replace("/*MERCHANTS*/[]", json.dumps(rows, ensure_ascii=False, separators=(",", ":")))
out = os.path.join(os.path.dirname(here), "app", "src", "main", "assets", "index.html")
os.makedirs(os.path.dirname(out), exist_ok=True)
open(out, "w", encoding="utf-8").write(html)
print(f"{len(rows)} commercants -> {out}")
