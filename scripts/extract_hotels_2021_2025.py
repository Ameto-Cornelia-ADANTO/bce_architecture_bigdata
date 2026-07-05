"""
Extraction des entreprises hôtelières de 2021 à 2025
Sans charger tout activity.csv en mémoire
"""
import csv
from pymongo import MongoClient
from pathlib import Path
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

# Codes NACE Hôtellerie
HOTEL_NACE_CODES = [
    "55100", "55201", "55202", "55203", "55204",
    "55209", "55300", "55400", "55900"
]

def clean_number(x):
    if not x:
        return None
    return str(x).replace('.', '').strip()

def extract_hotels():
    """Extrait les hôtels depuis 2021"""
    
    log.info("📂 Lecture de activity.csv ligne par ligne...")
    
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    # Collection pour les hôtels
    if 'hotels_target' in db.list_collection_names():
        db.hotels_target.drop()
        log.info("🗑️ Ancienne hotels_target supprimée")
    
    path = Path("/opt/airflow/data/activity.csv")
    
    # 1. Récupérer toutes les entreprises
    enterprises = {}
    for doc in db.enterprise_silver.find({}, {"enterprise_number": 1, "name": 1, "status": 1}):
        enterprises[doc.get("enterprise_number")] = doc
    
    log.info(f"📊 {len(enterprises)} entreprises dans Silver")
    
    # 2. Lire activity.csv ligne par ligne
    hotel_enterprises = set()
    total = 0
    
    with open(path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        
        # Trouver les colonnes
        en_col = None
        nace_col = None
        classif_col = None
        
        for col in reader.fieldnames:
            col_lower = col.lower()
            if 'enterprise' in col_lower or 'number' in col_lower:
                en_col = col
            if 'nace' in col_lower:
                nace_col = col
            if 'class' in col_lower:
                classif_col = col
        
        log.info(f"📌 Colonnes: {en_col}, {nace_col}, {classif_col}")
        
        for row in reader:
            total += 1
            if total % 100000 == 0:
                log.info(f"  ✅ {total} lignes traitées...")
            
            en = row.get(en_col, '').strip()
            if not en:
                continue
            
            en = clean_number(en)
            if not en:
                continue
            
            nace = row.get(nace_col, '').strip()
            classif = row.get(classif_col, '').strip()
            
            # Vérifier si c'est un hôtel (MAIN + NACE hôtelier)
            if classif == 'MAIN' and nace in HOTEL_NACE_CODES:
                hotel_enterprises.add(en)
    
    log.info(f"✅ {total} lignes traitées")
    log.info(f"🏨 {len(hotel_enterprises)} hôtels identifiés")
    
    # 3. Enrichir avec les données de Silver
    hotels = []
    for en in hotel_enterprises:
        if en in enterprises:
            doc = enterprises[en]
            doc['is_hotel'] = True
            doc['hotel_match'] = 'nace'
            hotels.append(doc)
    
    # 4. Insérer dans hotels_target
    if hotels:
        db.hotels_target.insert_many(hotels)
        log.info(f"✅ {len(hotels)} hôtels insérés dans hotels_target")
    
    # 5. Statistiques
    total_hotels = db.hotels_target.count_documents({})
    log.info(f"📊 hotels_target: {total_hotels} documents")
    
    client.close()

if __name__ == "__main__":
    extract_hotels()
