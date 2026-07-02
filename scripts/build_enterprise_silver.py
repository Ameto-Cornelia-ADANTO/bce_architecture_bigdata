"""
Silver Layer - Version adaptée au code.csv du prof
"""
from pymongo import MongoClient, UpdateOne
from datetime import datetime
import logging
import csv
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

MONGO_URI = "mongodb://mongo:27017/"
DB_NAME = "bce_db"
SOURCE_COLL = "enterprises"
TARGET_COLL = "enterprise_silver"
BATCH_SIZE = 5000

def load_labels(csv_path):
    """Charge les labels depuis le code.csv du prof"""
    labels = {}
    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            category = row.get("Category", "").strip()
            code = row.get("Code", "").strip()
            desc = row.get("Description", "").strip()
            lang = row.get("Language", "").strip().upper()
            if category and code and desc and lang == "FR":
                labels[(category, code)] = desc
    log.info(f"✅ {len(labels)} labels FR chargés")
    
    categories = set()
    for k in labels.keys():
        categories.add(k[0])
    log.info(f"📊 Catégories disponibles: {sorted(categories)}")
    
    return labels

def normalize_date(date_str):
    if not date_str:
        return date_str
    try:
        if "-" in date_str:
            parts = date_str.split("-")
            if len(parts) == 3 and len(parts[0]) == 2:
                return f"{parts[2]}-{parts[1]}-{parts[0]}"
        return date_str
    except:
        return date_str

def get_label(labels, category, code):
    """Récupère un label depuis une catégorie"""
    if not code or code == "nan":
        return None
    code_str = str(code).strip()
    result = labels.get((category, code_str))
    if result:
        return result
    if '.' in code_str:
        code_int = code_str.split('.')[0]
        result = labels.get((category, code_int))
        if result:
            return result
    return None

def build_silver_document(doc, labels):
    silver = dict(doc)
    silver["start_date"] = normalize_date(silver.get("start_date", ""))
    silver["activities"] = silver.get("activities", [])
    silver["addresses"] = silver.get("addresses", [])
    silver["denominations"] = silver.get("denominations", [])
    
    status = str(silver.get("status", "")).strip()
    if status:
        silver["status_label"] = get_label(labels, "Status", status) or get_label(labels, "ActivityGroup", status)
    
    jf = silver.get("juridical_form")
    if jf and str(jf) != "nan":
        silver["juridical_form_label"] = get_label(labels, "JuridicalForm", jf) or get_label(labels, "ActivityGroup", jf)
    
    toe = silver.get("type_of_enterprise")
    if toe:
        silver["type_of_enterprise_label"] = get_label(labels, "TypeOfEnterprise", toe) or get_label(labels, "ActivityGroup", toe)
    
    js = silver.get("juridical_situation")
    if js and str(js) != "nan":
        silver["juridical_situation_label"] = get_label(labels, "JuridicalSituation", js) or get_label(labels, "ActivityGroup", js)
    
    jfc = silver.get("juridical_form_cac")
    if jfc and str(jfc) != "nan":
        silver["juridical_form_cac_label"] = get_label(labels, "JuridicalFormCAC", jfc) or get_label(labels, "ActivityGroup", jfc)
    
    silver["silver_version"] = "1.0"
    silver["silver_processed_at"] = datetime.now()
    return silver

def run(code_csv_path, limit=None):
    labels = load_labels(code_csv_path)
    
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    source = db[SOURCE_COLL]
    target = db[TARGET_COLL]
    
    total = source.count_documents({})
    log.info(f"📊 {total} documents à traiter")
    
    processed = 0
    skip = 0
    errors = 0
    
    while skip < total:
        try:
            batch = list(source.find({}).skip(skip).limit(BATCH_SIZE))
            
            if not batch:
                break
            
            operations = []
            for doc in batch:
                try:
                    silver_doc = build_silver_document(doc, labels)
                    operations.append(
                        UpdateOne(
                            {"enterprise_number": silver_doc["enterprise_number"]},
                            {"$set": silver_doc},
                            upsert=True
                        )
                    )
                except Exception as e:
                    errors += 1
                    log.error(f"Erreur doc {doc.get('enterprise_number')}: {e}")
            
            if operations:
                try:
                    target.bulk_write(operations, ordered=False)
                    processed += len(operations)
                    log.info(f"  ✅ Batch {skip//BATCH_SIZE + 1}: {processed}/{total} traités")
                except Exception as e:
                    log.error(f"Erreur batch: {e}")
                    errors += 1
            
            skip += BATCH_SIZE
            
            if limit and processed >= limit:
                break
                
        except Exception as e:
            log.error(f"Erreur à skip={skip}: {e}")
            skip += BATCH_SIZE
            continue
    
    final_count = target.count_documents({})
    log.info(f"✅ Terminé: {final_count} documents dans Silver (errors: {errors})")

if __name__ == "__main__":
    import sys
    code_csv = "/opt/airflow/data/code.csv"
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else None
    run(code_csv, limit)
