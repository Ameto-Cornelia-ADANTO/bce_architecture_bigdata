"""
JOUR 2 - PART 1 : Nettoyage Silver (MongoDB)

enterprise_finale (Bronze, intact) -> enterprise_silver (nouvelle collection)

Transformations appliquees :
  1. StartDate DD-MM-YYYY -> YYYY-MM-DD
  2. Dedup activites sur (NaceCode, Classification) exact
  3. Adresse unique : on garde uniquement TypeOfAddress == "REGO"
  4. Denomination principale : TypeOfDenomination == "1" en premier
  5. Decodage codes -> labels FR via code.csv (Status, JuridicalForm, Nace2008, Nace2025, ...)

Usage:
    python build_silver.py --code-csv /path/to/code.csv --mongo-uri mongodb://localhost:27017 --db XXX
"""

import argparse
import csv
import logging
from datetime import datetime

from pymongo import MongoClient, UpdateOne

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("build_silver")

BATCH_SIZE = 1000


# ---------------------------------------------------------------------------
# 1. Chargement du referentiel code.csv (FR uniquement)
# ---------------------------------------------------------------------------
def load_code_lookup(code_csv_path: str) -> dict:
    """
    Retourne un dict {(Category, Code): Description} en ne gardant que Language == "FR".

    Categories utiles ici : Status, JuridicalForm, JuridicalFormCAC,
    Nace2003, Nace2008, Nace2025 (selon la version utilisee dans activities[]).
    """
    lookup = {}
    with open(code_csv_path, encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row["Language"] != "FR":
                continue
            key = (row["Category"], row["Code"])
            lookup[key] = row["Description"]
    log.info("code.csv charge : %d entrees FR", len(lookup))
    return lookup


def label_for(lookup: dict, category: str, code: str | None) -> str | None:
    if not code:
        return None
    return lookup.get((category, code))


def nace_category_for_version(nace_version: str) -> str:
    return {"2003": "Nace2003", "2008": "Nace2008", "2025": "Nace2025"}.get(
        nace_version, "Nace2008"
    )


# ---------------------------------------------------------------------------
# 2. Normalisation des dates
# ---------------------------------------------------------------------------
def normalize_date(date_str: str | None) -> str | None:
    """"02-01-2021" -> "2021-01-02". Retourne None si vide/invalide."""
    if not date_str:
        return None
    try:
        return datetime.strptime(date_str, "%d-%m-%Y").strftime("%Y-%m-%d")
    except ValueError:
        log.warning("Date invalide ignoree: %r", date_str)
        return None


# ---------------------------------------------------------------------------
# 3. Deduplication des activites
# ---------------------------------------------------------------------------
def dedup_activities(activities: list) -> list:
    """
    Cle de dedup = (NaceCode, Classification) exact.
    Deux codes differents (ex: 70220 vs 70200) sont TOUJOURS conserves,
    meme s'ils viennent de versions Nace differentes.
    On garde la premiere occurrence rencontree pour chaque cle.
    """
    seen = set()
    result = []
    for act in activities or []:
        key = (act.get("NaceCode"), act.get("Classification"))
        if key in seen:
            continue
        seen.add(key)
        result.append(act)
    return result


def enrich_activities_with_labels(activities: list, lookup: dict) -> list:
    enriched = []
    for act in activities:
        category = nace_category_for_version(act.get("NaceVersion"))
        act = dict(act)  # copie pour ne pas muter l'original
        act["NaceLabel"] = label_for(lookup, category, act.get("NaceCode"))
        enriched.append(act)
    return enriched


# ---------------------------------------------------------------------------
# 4. Adresse unique (REGO uniquement)
# ---------------------------------------------------------------------------
def filter_registered_address(addresses: list) -> dict | None:
    for addr in addresses or []:
        if addr.get("TypeOfAddress") == "REGO":
            return addr
    return None


# ---------------------------------------------------------------------------
# 5. Denomination principale
# ---------------------------------------------------------------------------
def split_denominations(denominations: list) -> tuple[dict | None, list]:
    """Retourne (denomination_principale, autres_denominations)."""
    main = None
    others = []
    for d in denominations or []:
        if d.get("TypeOfDenomination") == "1" and main is None:
            main = d
        else:
            others.append(d)
    return main, others


# ---------------------------------------------------------------------------
# 6. Transformation d'un document
# ---------------------------------------------------------------------------
def transform_document(doc: dict, lookup: dict) -> dict:
    activities = dedup_activities(doc.get("activities", []))
    activities = enrich_activities_with_labels(activities, lookup)

    main_denomination, secondary_denominations = split_denominations(
        doc.get("denominations", [])
    )

    silver = {
        "EnterpriseNumber": doc["EnterpriseNumber"],
        "Status": doc.get("Status"),
        "StatusLabel": label_for(lookup, "Status", doc.get("Status")),
        "JuridicalSituation": doc.get("JuridicalSituation"),
        "TypeOfEnterprise": doc.get("TypeOfEnterprise"),
        "JuridicalForm": doc.get("JuridicalForm"),
        "JuridicalFormLabel": label_for(lookup, "JuridicalForm", doc.get("JuridicalForm")),
        "JuridicalFormCAC": doc.get("JuridicalFormCAC"),
        "JuridicalFormCACLabel": label_for(
            lookup, "JuridicalForm", doc.get("JuridicalFormCAC")
        ),
        "StartDate": normalize_date(doc.get("StartDate")),
        "denomination": main_denomination,
        "denominations_secondaires": secondary_denominations,
        "address": filter_registered_address(doc.get("addresses", [])),
        "activities": activities,
        "_silver_built_at": datetime.utcnow().isoformat(),
    }
    return silver


# ---------------------------------------------------------------------------
# 7. Pipeline principal
# ---------------------------------------------------------------------------
def build_silver(mongo_uri: str, db_name: str, code_csv_path: str):
    lookup = load_code_lookup(code_csv_path)

    client = MongoClient(mongo_uri)
    db = client[db_name]
    bronze = db["enterprise_finale"]
    silver = db["enterprise_silver"]

    total = bronze.count_documents({})
    log.info("Enterprises en Bronze : %d", total)

    operations = []
    processed = 0

    for doc in bronze.find({}, no_cursor_timeout=True).batch_size(500):
        silver_doc = transform_document(doc, lookup)
        operations.append(
            UpdateOne(
                {"EnterpriseNumber": silver_doc["EnterpriseNumber"]},
                {"$set": silver_doc},
                upsert=True,
            )
        )
        processed += 1

        if len(operations) >= BATCH_SIZE:
            silver.bulk_write(operations, ordered=False)
            log.info("Progression : %d / %d", processed, total)
            operations = []

    if operations:
        silver.bulk_write(operations, ordered=False)

    log.info("Termine. %d documents ecrits dans enterprise_silver.", processed)

    # Index utiles pour la Part 2 (filtrage hotellerie)
    silver.create_index("EnterpriseNumber", unique=True)
    silver.create_index("Status")
    silver.create_index("TypeOfEnterprise")
    silver.create_index("JuridicalForm")
    silver.create_index("activities.NaceCode")
    silver.create_index("activities.Classification")
    log.info("Index crees sur enterprise_silver.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Construit la couche Silver KBO")
    parser.add_argument("--code-csv", required=True, help="Chemin vers code.csv")
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    parser.add_argument("--db", required=True, help="Nom de la base MongoDB")
    args = parser.parse_args()

    build_silver(args.mongo_uri, args.db, args.code_csv)