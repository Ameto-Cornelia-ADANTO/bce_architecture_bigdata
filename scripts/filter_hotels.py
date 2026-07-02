"""
Filtrage des entreprises hôtelières depuis Silver
"""
from pymongo import MongoClient
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

# Codes NACE Hôtellerie
HOTEL_NACE_CODES = [
    "55100", "55201", "55202", "55203", "55204",
    "55209", "55300", "55400", "55900"
]

# Formes juridiques à exclure (entités publiques)
EXCLUDED_FORMS = [
    "110", "114", "116", "117",  # Services publics
    "301", "302", "303",         # Services fédéraux
    "310", "320", "325", "330", "340", "350",  # Autorités régionales
    "400", "411", "412", "413", "414", "415", "416", "417", "418", "419", "420"  # Communes
]

def is_hotel(doc):
    """Vérifie si une entreprise est hôtelière"""
    # Status actif
    status = doc.get('status', '')
    if status not in ['AC', 'Active']:
        return False
    
    # Type d'entreprise
    if doc.get('type_of_enterprise') != 2:
        return False
    
    # Forme juridique exclue
    jf = str(doc.get('juridical_form', ''))
    if jf in EXCLUDED_FORMS:
        return False
    
    # Vérifier les activités
    activities = doc.get('activities', [])
    for act in activities:
        if act.get('Classification') == 'MAIN':
            nace = act.get('NaceCode', '')
            if nace in HOTEL_NACE_CODES:
                return True
    
    return False

def filter_hotels():
    """Extrait les hôtels de Silver"""
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    silver = db.enterprise_silver
    hotels = db.hotels_target
    
    hotels.create_index('enterprise_number', unique=True)
    hotels.drop()  # Nettoyer l'ancienne collection
    
    total = silver.count_documents({})
    log.info(f"📊 {total} entreprises dans Silver")
    
    count = 0
    for doc in silver.find():
        if is_hotel(doc):
            doc['is_hotel'] = True
            hotels.insert_one(doc)
            count += 1
            if count % 100 == 0:
                log.info(f"  🏨 {count} hôtels trouvés...")
    
    log.info(f"🏨 Total: {count} hôtels identifiés")
    client.close()

if __name__ == "__main__":
    filter_hotels()
