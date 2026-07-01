#!/usr/bin/env python3
from pymongo import MongoClient
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

COMPANIES = [
    {"enterprise_number": "0203430576", "name": "SNCB", "status": "Active"},
    {"enterprise_number": "0836157420", "name": "Apple Retail Belgium", "status": "Active"},
    {"enterprise_number": "0878065378", "name": "Google Belgium", "status": "Active"},
    {"enterprise_number": "0477470187", "name": "Proximus", "status": "Active"},
    {"enterprise_number": "0202206162", "name": "Belfius Bank", "status": "Active"},
    {"enterprise_number": "0403435176", "name": "KBC Bank", "status": "Active"},
    {"enterprise_number": "0475324804", "name": "Colruyt Group", "status": "Active"},
    {"enterprise_number": "0403458646", "name": "Delhaize", "status": "Active"},
    {"enterprise_number": "0403230605", "name": "Solvay", "status": "Active"},
    {"enterprise_number": "0404020147", "name": "UCB", "status": "Active"},
]

def inject():
    client = MongoClient("mongodb://mongo:27017/")
    db = client.bce_db
    inserted = 0
    for company in COMPANIES:
        company["inserted_at"] = datetime.now()
        company["updated_at"] = datetime.now()
        try:
            db.enterprises.update_one(
                {"enterprise_number": company["enterprise_number"]},
                {"$set": company},
                upsert=True
            )
            inserted += 1
            log.info(f"✅ {company['name']}")
        except Exception as e:
            log.error(f"❌ Erreur: {e}")
    log.info(f"📊 Total: {db.enterprises.count_documents({})}")
    client.close()

if __name__ == "__main__":
    inject()
