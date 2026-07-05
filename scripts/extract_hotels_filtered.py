"""
Extraction des hôtels avec TOUS les filtres du prof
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

# Formes juridiques à EXCLURE (entités publiques)
EXCLUDED_FORMS = [
    "110", "114", "116", "117",  # Services publics
    "301", "302", "303",         # Services fédéraux
    "310", "320", "325", "330", "340", "350",  # Autorités régionales
    "400", "411", "412", "413", "414", "415", "416", "417", "418", "419", "420"  # Communes, CPAS
]

def clean_number(x):
    if not x:
        return None
    return str(x).replace('.', '').strip()

def extract_hotels_filtered():
    """Extrait les hôtels avec TOUS les filtres du prof"""
    
    log.info("📂 Lecture de activity.csv...")
    
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    # Nettoyer l'ancienne collection
    if 'hotels_target' in db.list_collection_names():
        db.hotels_target.drop()
        log.info("🗑️ Ancienne hotels_target supprimée")
    
    # 1. Récupérer les entreprises avec leurs infos
    enterprises = {}
    for doc in db.enterprise_silver.find({}, {
        "enterprise_number": 1, "name": 1, "status": 1,
        "type_of_enterprise": 1, "juridical_form": 1
    }):
        enterprises[doc.get("enterprise_number")] = doc
    
    log.info(f"📊 {len(enterprises)} entreprises dans Silver")
    
    # 2. Lire activity.csv
    path = Path("/opt/airflow/data/activity.csv")
    hotel_enterprises = set()
    total = 0
    
    with open(path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        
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
            
            en = clean_number(row.get(en_col, ''))
            if not en:
                continue
            
            nace = row.get(nace_col, '').strip()
            classif = row.get(classif_col, '').strip()
            
            # FILTRES DU PROF :
            # 1. Classification = MAIN
            # 2. NaceCode dans la liste hôtelière
            if classif == 'MAIN' and nace in HOTEL_NACE_CODES:
                # 3. Vérifier les infos de l'entreprise
                ent = enterprises.get(en)
                if not ent:
                    continue
                
                # 4. Status = AC
                if ent.get('status') != 'AC':
                    continue
                
                # 5. TypeOfEnterprise = 2 (personne morale privée)
                if ent.get('type_of_entreprise') != 2:
                    continue
                
                # 6. Forme juridique exclue ?
                jf = str(ent.get('juridical_form', '')).strip()
                if jf in EXCLUDED_FORMS:
                    continue
                
                hotel_enterprises.add(en)
    
    log.info(f"✅ {total} lignes traitées")
    log.info(f"🏨 {len(hotel_enterprises)} hôtels identifiés (filtres prof appliqués)")
    
    # 3. Insérer dans hotels_target
    hotels = []
    for en in hotel_enterprises:
        if en in enterprises:
            doc = enterprises[en]
            doc['is_hotel'] = True
            doc['hotel_match'] = 'nace_filtered'
            hotels.append(doc)
    
    if hotels:
        db.hotels_target.insert_many(hotels)
        log.info(f"✅ {len(hotels)} hôtels insérés dans hotels_target")
    
    total_hotels = db.hotels_target.count_documents({})
    log.info(f"📊 hotels_target: {total_hotels} documents")
    
    client.close()

if __name__ == "__main__":
    extract_hotels_filtered()
