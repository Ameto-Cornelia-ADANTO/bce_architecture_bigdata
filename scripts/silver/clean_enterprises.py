"""
Silver Layer - Nettoyage et enrichissement des données entreprises
"""
from pymongo import MongoClient
from datetime import datetime
import pandas as pd
import logging
import re

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# Mapping des codes vers labels
STATUS_MAPPING = {
    "AC": "Actif",
    "INACTIVE": "Inactif",
    "CLOSED": "Fermé",
    "BANKRUPT": "En faillite"
}

JURIDICAL_FORM_MAPPING = {
    "610": "Société à responsabilité limitée",
    "611": "Société à responsabilité limitée unipersonnelle",
    "620": "Société anonyme",
    "621": "Société coopérative",
    "630": "Association sans but lucratif",
    "640": "Fondation",
    "650": "Entreprise individuelle",
    "660": "Société en nom collectif",
    "670": "Société en commandite",
    "680": "Groupement d'intérêt économique",
    "690": "Autre forme juridique"
}

NACE_CODES = {
    "55100": "Hôtels et hébergement similaire",
    "55201": "Auberges de jeunesse",
    "55202": "Centres et villages de vacances",
    "55203": "Gîtes de vacances, appartements et meublés",
    "55204": "Chambres d'hôtes",
    "55209": "Autres hébergements de courte durée n.c.a.",
    "55300": "Terrains de camping et parcs pour caravanes",
    "55400": "Intermédiation pour l'hébergement",
    "55900": "Autres hébergements"
}

class SilverCleaner:
    """Nettoyage des données pour la couche Silver"""
    
    def __init__(self, uri="mongodb://mongo:27017/"):
        self.client = MongoClient(uri)
        self.db = self.client.bce_db
        self.silver_collection = self.db.enterprise_silver
        
        # Créer les index
        self.silver_collection.create_index("enterprise_number", unique=True)
        self.silver_collection.create_index("normalized.start_date")
        self.silver_collection.create_index("activities.nace_code")
        log.info("✅ Silver collection prête")
    
    def normalize_date(self, date_str):
        """Convertit DD-MM-YYYY en YYYY-MM-DD"""
        if not date_str:
            return None
        try:
            # Si c'est déjà YYYY-MM-DD
            if re.match(r'^\d{4}-\d{2}-\d{2}$', date_str):
                return date_str
            # Si c'est DD-MM-YYYY
            if re.match(r'^\d{2}-\d{2}-\d{4}$', date_str):
                day, month, year = date_str.split('-')
                return f"{year}-{month}-{day}"
            # Si c'est DD/MM/YYYY
            if re.match(r'^\d{2}/\d{2}/\d{4}$', date_str):
                day, month, year = date_str.split('/')
                return f"{year}-{month}-{day}"
            return None
        except:
            return None
    
    def deduplicate_activities(self, activities):
        """Déduplique les activités (même code + même classification)"""
        if not activities:
            return []
        
        seen = set()
        unique = []
        for act in activities:
            key = f"{act.get('NaceCode', '')}_{act.get('Classification', '')}"
            if key not in seen:
                seen.add(key)
                # Ajouter le label si disponible
                nace_code = act.get('NaceCode', '')
                if nace_code in NACE_CODES:
                    act['NaceLabel'] = NACE_CODES[nace_code]
                unique.append(act)
        return unique
    
    def clean_addresses(self, addresses):
        """Garde uniquement les adresses REGO (siège social)"""
        if not addresses:
            return []
        return [addr for addr in addresses if addr.get('TypeOfAddress') == 'REGO']
    
    def get_main_denomination(self, denominations):
        """Extrait la dénomination principale (TypeOfDenomination = 1)"""
        if not denominations:
            return None, []
        
        main = None
        others = []
        for denom in denominations:
            if denom.get('TypeOfDenomination') == '1':
                main = denom
            else:
                others.append(denom)
        return main, others
    
    def add_labels(self, doc):
        """Ajoute les labels aux codes"""
        # Status label
        status = doc.get('status', '')
        doc['status_label'] = STATUS_MAPPING.get(status, status)
        
        # Juridical form label
        jf = doc.get('juridical_form', '')
        doc['juridical_form_label'] = JURIDICAL_FORM_MAPPING.get(jf, jf)
        
        return doc
    
    def clean_document(self, doc):
        """Nettoie un document complet"""
        cleaned = {}
        
        # 1. Copier les champs de base
        cleaned['enterprise_number'] = doc.get('enterprise_number')
        cleaned['name'] = doc.get('name')
        cleaned['status'] = doc.get('status')
        cleaned['juridical_form'] = doc.get('juridical_form')
        cleaned['type_of_enterprise'] = doc.get('type_of_enterprise')
        cleaned['juridical_situation'] = doc.get('juridical_situation')
        
        # 2. Normalisation des dates
        raw_start = doc.get('start_date')
        cleaned['normalized'] = {
            'start_date': self.normalize_date(raw_start),
            'raw_start_date': raw_start,
            'inserted_at': doc.get('inserted_at'),
            'updated_at': datetime.now()
        }
        
        # 3. Adresse unique (REGO uniquement)
        addresses = doc.get('addresses', [])
        cleaned['addresses'] = self.clean_addresses(addresses)
        
        # 4. Dénomination principale
        denominations = doc.get('denominations', [])
        main_denom, other_denoms = self.get_main_denomination(denominations)
        cleaned['main_denomination'] = main_denom
        cleaned['other_denominations'] = other_denoms
        
        # 5. Activités dédupliquées
        activities = doc.get('activities', [])
        cleaned['activities'] = self.deduplicate_activities(activities)
        
        # 6. Ajouter les labels
        cleaned = self.add_labels(cleaned)
        
        # 7. Métadonnées
        cleaned['silver_version'] = '1.0'
        cleaned['silver_processed_at'] = datetime.now()
        cleaned['source'] = 'silver_cleaner'
        
        return cleaned
    
    def process_all(self, limit=None):
        """Traite toutes les entreprises"""
        log.info("🚀 Début du nettoyage Silver...")
        
        # Récupérer les entreprises depuis Bronze
        bronze_collection = self.db.enterprises
        
        query = {}
        if limit:
            cursor = bronze_collection.find(query).limit(limit)
        else:
            cursor = bronze_collection.find(query)
        
        total = bronze_collection.count_documents(query)
        log.info(f"📊 {total} entreprises à traiter")
        
        processed = 0
        for doc in cursor:
            try:
                cleaned = self.clean_document(doc)
                
                # Upsert dans Silver
                self.silver_collection.update_one(
                    {"enterprise_number": cleaned["enterprise_number"]},
                    {"$set": cleaned},
                    upsert=True
                )
                processed += 1
                if processed % 10000 == 0:
                    log.info(f"  ✅ {processed}/{total} entreprises traitées")
            except Exception as e:
                log.error(f"  ❌ Erreur {doc.get('enterprise_number')}: {e}")
        
        log.info(f"✅ Silver terminé: {processed} entreprises traitées")
        return processed

if __name__ == "__main__":
    cleaner = SilverCleaner()
    cleaner.process_all()