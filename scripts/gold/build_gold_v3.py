"""
JOUR 3 - PART 1 (v3, sans Spark) : Gold Layer a partir des vrais CSV NBB

Version pure Python (hdfs + pymongo), sans dependance Spark puisqu'aucun
conteneur Spark n'existe dans l'architecture actuelle. Meme logique de
parsing et d'extraction que build_gold_v2.py (voir ce fichier pour le
detail des corrections apportees : format reel des CSV, anti double-
comptage, enrichissement adresse).

Le volume (quelques milliers de CSV) ne justifie de toute facon pas
Spark ; la lecture sequentielle via le client hdfs suffit largement.

Usage (depuis l'interieur du conteneur airflow_webserver, ou tout
conteneur ayant acces reseau a namenode:9870 et mongodb_bce:27017) :

    python3 build_gold_v3.py \
        --hdfs-url http://namenode:9870 \
        --mongo-uri mongodb://mongodb_bce:27017 \
        --db bce_db
"""

import argparse
import logging
import re
from datetime import datetime, timezone

from hdfs import InsecureClient
from pymongo import MongoClient, UpdateOne

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("build_gold_v3")

LINE_REGEX = re.compile(r'^"([^"]*)","([^"]*)"$')

FIELD_RULES = {
    "chiffre_affaires": [("70",)],
    "achats": [("60",), ("60/61",)],
    "variation_stocks": [("71",)],
    "ebit": [("9901",)],
    "resultat_net": [("9904",)],
    "tresorerie": [("54", "55"), ("54/58",)],
    "dettes_financieres": [("17", "43"), ("17",), ("17/49",)],
    "fonds_propres": [("10/15",), ("10", "11", "12", "13", "14", "15")],
    "capital_souscrit": [("100",), ("10/11",)],
}

ADDRESS_KEYS = {
    "Entity address street": "street",
    "Entity address number": "number",
    "Entity postal code": "postal_code",
    "Entity city": "city",
    "Entity country": "country",
}


# ---------------------------------------------------------------------------
# Parsing (identique a build_gold_v2.py)
# ---------------------------------------------------------------------------
def parse_filing(content: str):
    metadata = {}
    codes = {}
    for line in content.splitlines():
        line = line.strip()
        if not line:
            continue
        m = LINE_REGEX.match(line)
        if not m:
            continue
        key, value = m.group(1), m.group(2)
        if " " in key:
            metadata[key] = value
        else:
            codes[key] = value
    return metadata, codes


def safe_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def extract_field(codes: dict, field: str):
    for code_group in FIELD_RULES[field]:
        present = [c for c in code_group if c in codes]
        if present:
            values = [safe_float(codes[c]) for c in present]
            values = [v for v in values if v is not None]
            if values:
                return sum(values)
    return None


def extract_address(metadata: dict):
    address = {v: metadata.get(k) for k, v in ADDRESS_KEYS.items()}
    if not any(address.values()):
        return None
    return address


def safe_div(numerator, denominator):
    if numerator is None or denominator in (None, 0):
        return None
    return numerator / denominator


def compute_year_record(year: int, filing_ref: str, fields: dict):
    ca = fields.get("chiffre_affaires")
    achats = fields.get("achats")
    variation_stocks = fields.get("variation_stocks")
    resultat_net = fields.get("resultat_net")
    fonds_propres = fields.get("fonds_propres")
    tresorerie = fields.get("tresorerie")
    dettes_financieres = fields.get("dettes_financieres")

    marge_brute = None
    if ca is not None:
        marge_brute = ca - (achats or 0) + (variation_stocks or 0)

    marge_nette_pct = safe_div(resultat_net, ca)
    roe_pct = safe_div(resultat_net, fonds_propres)
    taux_endettement_pct = safe_div(dettes_financieres, fonds_propres)

    return {
        "year": year,
        "filing_ref": filing_ref,
        "ca": ca,
        "achats": achats,
        "variation_stocks": variation_stocks,
        "ebit": fields.get("ebit"),
        "resultat_net": resultat_net,
        "tresorerie": tresorerie,
        "dettes_financieres": dettes_financieres,
        "fonds_propres": fonds_propres,
        "capital_souscrit": fields.get("capital_souscrit"),
        "marge_brute": marge_brute,
        "ratios": {
            "marge_nette_pct": marge_nette_pct * 100 if marge_nette_pct is not None else None,
            "roe_pct": roe_pct * 100 if roe_pct is not None else None,
            "ratio_liquidite": safe_div(tresorerie, dettes_financieres),
            "taux_endettement_pct": taux_endettement_pct * 100 if taux_endettement_pct is not None else None,
        },
    }


# ---------------------------------------------------------------------------
# Parcours HDFS (recursif, sequentiel)
# ---------------------------------------------------------------------------
def walk_csv_files(client: InsecureClient, base: str = "/bronze/nbb"):
    """Genere (bce, year, filing_ref, contenu) pour chaque CSV trouve."""
    bces = client.list(base)
    total = len(bces)
    for i, bce in enumerate(bces, 1):
        if i % 500 == 0 or i == total:
            log.info("Progression entreprises : %d / %d", i, total)
        bce_path = f"{base}/{bce}"
        try:
            years = client.list(bce_path)
        except Exception as e:
            log.warning("Impossible de lister %s : %s", bce_path, e)
            continue

        for year in years:
            csv_dir = f"{bce_path}/{year}/csv"
            try:
                files = client.list(csv_dir)
            except Exception:
                continue
            for fname in files:
                fpath = f"{csv_dir}/{fname}"
                try:
                    status = client.status(fpath)
                    if status["type"] != "FILE":
                        continue
                    with client.read(fpath) as reader:
                        content = reader.read().decode("utf-8", errors="replace")
                except Exception as e:
                    log.warning("Erreur lecture %s : %s", fpath, e)
                    continue
                filing_ref = fname.replace(".csv", "")
                yield bce, int(year), filing_ref, content


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main(hdfs_url: str, mongo_uri: str, db_name: str):
    client = InsecureClient(hdfs_url, user="root")

    by_bce = {}
    address_by_bce = {}
    name_by_bce = {}

    processed = 0
    for bce, year, filing_ref, content in walk_csv_files(client):
        metadata, codes = parse_filing(content)
        fields = {name: extract_field(codes, name) for name in FIELD_RULES}
        year_record = compute_year_record(year, filing_ref, fields)

        by_bce.setdefault(bce, []).append(year_record)

        if bce not in address_by_bce:
            address = extract_address(metadata)
            if address:
                address_by_bce[bce] = address
        if bce not in name_by_bce:
            name = metadata.get("Entity name")
            if name:
                name_by_bce[bce] = name

        processed += 1
        if processed % 1000 == 0:
            log.info("Fichiers CSV traites : %d", processed)

    log.info("Total fichiers CSV traites : %d (entreprises : %d)", processed, len(by_bce))

    mongo_client = MongoClient(mongo_uri)
    db = mongo_client[db_name]
    hotel_gold = db["hotel_gold"]
    enterprise_silver = db["enterprise_silver"]

    # --- Upsert hotel_gold ---
    gold_ops = []
    for bce, years in by_bce.items():
        years_sorted = sorted(years, key=lambda y: y["year"])
        gold_ops.append(
            UpdateOne(
                {"enterprise_number": bce},
                {"$set": {
                    "enterprise_number": bce,
                    "years": years_sorted,
                    "last_updated": datetime.now(timezone.utc).isoformat(),
                }},
                upsert=True,
            )
        )
    for i in range(0, len(gold_ops), 500):
        hotel_gold.bulk_write(gold_ops[i:i + 500], ordered=False)
    log.info("hotel_gold mis a jour : %d entreprises", len(gold_ops))

    # --- Enrichissement enterprise_silver (adresse + nom) ---
    silver_ops = []
    for bce, address in address_by_bce.items():
        update = {"addresses": [address]}
        if bce in name_by_bce:
            update["name"] = name_by_bce[bce]
        silver_ops.append(UpdateOne({"enterprise_number": bce}, {"$set": update}))
    for i in range(0, len(silver_ops), 500):
        enterprise_silver.bulk_write(silver_ops[i:i + 500], ordered=False)
    log.info("enterprise_silver enrichi (adresses) : %d entreprises", len(silver_ops))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Construit hotel_gold depuis les vrais CSV NBB (sans Spark)")
    parser.add_argument("--hdfs-url", default="http://namenode:9870")
    parser.add_argument("--mongo-uri", default="mongodb://mongodb_bce:27017")
    parser.add_argument("--db", default="bce_db")
    args = parser.parse_args()

    main(args.hdfs_url, args.mongo_uri, args.db)