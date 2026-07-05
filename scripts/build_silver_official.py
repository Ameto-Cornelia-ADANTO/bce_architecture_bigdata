import argparse
import csv
import logging
from datetime import datetime
from pymongo import MongoClient, UpdateOne

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("build_silver")
BATCH_SIZE = 1000

def load_code_lookup(code_csv_path: str) -> dict:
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
    return {"2003": "Nace2003", "2008": "Nace2008", "2025": "Nace2025"}.get(nace_version, "Nace2008")

def normalize_date(date_str: str | None) -> str | None:
    if not date_str:
        return None
    try:
        return datetime.strptime(date_str, "%d-%m-%Y").strftime("%Y-%m-%d")
    except ValueError:
        log.warning("Date invalide ignoree: %r", date_str)
        return None

def dedup_activities(activities: list) -> list:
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
        act = dict(act)
        act["NaceLabel"] = label_for(lookup, category, act.get("NaceCode"))
        enriched.append(act)
    return enriched

def filter_registered_address(addresses: list) -> dict | None:
    for addr in addresses or []:
        if addr.get("TypeOfAddress") == "REGO":
            return addr
    return None

def split_denominations(denominations: list) -> tuple[dict | None, list]:
    main = None
    others = []
    for d in denominations or []:
        if d.get("TypeOfDenomination") == "1" and main is None:
            main = d
        else:
            others.append(d)
    return main, others

def transform_document(doc: dict, lookup: dict) -> dict:
    activities = dedup_activities(doc.get("activities", []))
    activities = enrich_activities_with_labels(activities, lookup)
    main_denomination, secondary_denominations = split_denominations(doc.get("denominations", []))
    
    silver = {
        "EnterpriseNumber": doc["EnterpriseNumber"],
        "Status": doc.get("Status"),
        "StatusLabel": label_for(lookup, "Status", doc.get("Status")),
        "JuridicalSituation": doc.get("JuridicalSituation"),
        "TypeOfEnterprise": doc.get("TypeOfEnterprise"),
        "JuridicalForm": doc.get("JuridicalForm"),
        "JuridicalFormLabel": label_for(lookup, "JuridicalForm", doc.get("JuridicalForm")),
        "JuridicalFormCAC": doc.get("JuridicalFormCAC"),
        "JuridicalFormCACLabel": label_for(lookup, "JuridicalForm", doc.get("JuridicalFormCAC")),
        "StartDate": normalize_date(doc.get("StartDate")),
        "denomination": main_denomination,
        "denominations_secondaires": secondary_denominations,
        "address": filter_registered_address(doc.get("addresses", [])),
        "activities": activities,
        "_silver_built_at": datetime.utcnow().isoformat()
    }
    return silver

def build_silver(mongo_uri: str, db_name: str, code_csv_path: str):
    lookup = load_code_lookup(code_csv_path)
    client = MongoClient(mongo_uri)
    db = client[db_name]
    
    # Utiliser enterprises comme source (car enterprise_finale n'existe pas)
    bronze = db["enterprises"] if "enterprises" in db.list_collection_names() else db["enterprise_finale"]
    silver = db["enterprise_silver_official"]
    
    total = bronze.count_documents({})
    log.info("Enterprises en Bronze : %d", total)
    
    operations = []
    processed = 0
    
    for doc in bronze.find({}, no_cursor_timeout=True).batch_size(500):
        # Adapter les noms de champs (enterprise_number vs EnterpriseNumber)
        if "enterprise_number" in doc:
            doc["EnterpriseNumber"] = doc["enterprise_number"]
        if "juridical_situation" in doc:
            doc["JuridicalSituation"] = doc["juridical_situation"]
        if "juridical_form" in doc:
            doc["JuridicalForm"] = doc["juridical_form"]
        if "juridical_form_cac" in doc:
            doc["JuridicalFormCAC"] = doc["juridical_form_cac"]
        if "type_of_enterprise" in doc:
            doc["TypeOfEnterprise"] = doc["type_of_enterprise"]
        if "start_date" in doc:
            doc["StartDate"] = doc["start_date"]
        if "status" in doc:
            doc["Status"] = doc["status"]
        
        silver_doc = transform_document(doc, lookup)
        operations.append(
            UpdateOne(
                {"EnterpriseNumber": silver_doc["EnterpriseNumber"]},
                {"": silver_doc},
                upsert=True
            )
        )
        processed += 1
        
        if len(operations) >= BATCH_SIZE:
            silver.bulk_write(operations, ordered=False)
            log.info("Progression : %d / %d", processed, total)
            operations = []
    
    if operations:
        silver.bulk_write(operations, ordered=False)
    
    log.info("Termine. %d documents ecrits dans enterprise_silver_official.", processed)
    
    silver.create_index("EnterpriseNumber", unique=True)
    silver.create_index("Status")
    silver.create_index("TypeOfEnterprise")
    silver.create_index("JuridicalForm")
    silver.create_index("activities.NaceCode")
    silver.create_index("activities.Classification")
    log.info("Index crees sur enterprise_silver_official.")

if __name__ == "__main__":
    import sys
    build_silver("mongodb://mongo:27017/", "bce_db", "/opt/airflow/data/code.csv")
