"""
Filtrage des entreprises hôtelières pour le scraping ciblé
"""
from pymongo import MongoClient
import logging

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# Codes NACE Hôtellerie (MAIN uniquement)
HOTEL_NACE_CODES = [
    "55100", "55201", "55202", "55203", "55204", 
    "55209", "55300", "55400", "55900"
]

# Formes juridiques à exclure (entités publiques)
EXCLUDED_JURIDICAL_FORMS = [
    "110", "114", "116", "117",  # Services publics
    "301", "302", "303",         # Services fédéraux
    "310", "320", "330", "340", "350",  # Autorités régionales
    "400", "411", "412", "413", "414", "415", "416", "417", "418", "419", "420"  # Communes, CPAS
]

class HotelFilter:
    """Filtre les entreprises hôtelières"""
    
    def __init__(self, uri="mongodb://mongo:27017/"):
        self.client = MongoClient(uri)
        self.db = self.client.bce_db
        self.hotels_collection = self.db.hotels_target
        self.state_db = self.client.state_db
        
        # Créer les index
        self.hotels_collection.create_index("enterprise_number", unique=True)
        self.state_db.downloads.create_index("enterprise_number")
        self.state_db.downloads.create_index("status")
        log.info("✅ Collections prêtes")
    
    def is_hotel(self, doc):
        """Vérifie si une entreprise est hôtelière"""
        # 1. Status actif
        if doc.get('status') != 'AC':
            return False
        
        # 2. Type d'entreprise
        if doc.get('type_of_enterprise') != '2':
            return False
        
        # 3. Forme juridique
        jf = doc.get('juridical_form', '')
        if jf in EXCLUDED_JURIDICAL_FORMS:
            return False
        
        # 4. Activités MAIN
        activities = doc.get('activities', [])
        for act in activities:
            if act.get('Classification') == 'MAIN':
                nace = act.get('NaceCode', '')
                if nace in HOTEL_NACE_CODES:
                    return True
        
        return False
    
    def filter_hotels(self, limit=None):
        """Extrait les entreprises hôtelières"""
        log.info("🏨 Filtrage des entreprises hôtelières...")
        
        # Récupérer depuis Silver
        silver_collection = self.db.enterprise_silver
        
        query = {}
        cursor = silver_collection.find(query)
        if limit:
            cursor = cursor.limit(limit)
        
        total = silver_collection.count_documents(query)
        log.info(f"📊 {total} entreprises dans Silver")
        
        hotels = []
        for doc in cursor:
            if self.is_hotel(doc):
                hotels.append(doc)
                if len(hotels) % 100 == 0:
                    log.info(f"  🏨 {len(hotels)} hôtels trouvés...")
        
        log.info(f"🏨 {len(hotels)} entreprises hôtelières trouvées")
        
        # Sauvegarder dans la collection hotels_target
        for hotel in hotels:
            self.hotels_collection.update_one(
                {"enterprise_number": hotel["enterprise_number"]},
                {"$set": hotel},
                upsert=True
            )
        
        return hotels
    
    def init_state_db(self):
        """Initialise la StateDB avec les hôtels en status=pending"""
        log.info("📌 Initialisation de la StateDB...")
        
        hotels = list(self.hotels_collection.find())
        log.info(f"🏨 {len(hotels)} hôtels à charger dans StateDB")
        
        for hotel in hotels:
            en = hotel["enterprise_number"]
            
            # Vérifier si déjà dans StateDB
            existing = self.state_db.downloads.find_one({
                "enterprise_number": en,
                "source": "nbb_hotels"
            })
            
            if not existing:
                doc = {
                    "enterprise_number": en,
                    "source": "nbb_hotels",
                    "status": "pending",
                    "metadata": {
                        "name": hotel.get("name"),
                        "juridical_form": hotel.get("juridical_form"),
                        "hotel_nace": self.get_hotel_nace(hotel)
                    },
                    "created_at": datetime.now(),
                    "last_updated": datetime.now(),
                    "retry_count": 0
                }
                self.state_db.downloads.insert_one(doc)
                log.info(f"  📌 {en} - {doc['metadata']['name']} ajouté")
        
        total = self.state_db.downloads.count_documents({"source": "nbb_hotels"})
        pending = self.state_db.downloads.count_documents({
            "source": "nbb_hotels", 
            "status": "pending"
        })
        log.info(f"📊 StateDB: {total} hôtels, {pending} en attente")
        
        return total
    
    def get_hotel_nace(self, doc):
        """Récupère le code NACE hôtelier de l'entreprise"""
        for act in doc.get('activities', []):
            if act.get('Classification') == 'MAIN':
                nace = act.get('NaceCode', '')
                if nace in HOTEL_NACE_CODES:
                    return nace
        return None

if __name__ == "__main__":
    from datetime import datetime
    filter = HotelFilter()
    hotels = filter.filter_hotels()
    filter.init_state_db()