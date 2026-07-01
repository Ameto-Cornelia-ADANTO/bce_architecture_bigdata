#!/usr/bin/env python
"""
Script d'initialisation MongoDB pour Python
Exécuté après le démarrage des conteneurs
"""

import sys
import time
from pathlib import Path
import logging
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# Ajouter le chemin des scripts
sys.path.append(str(Path(__file__).parent))
from mongodb_utils import EnterpriseRepository, StateRepository


def wait_for_mongodb(host='mongodb', port=27017, max_retries=30):
    """Attendre que MongoDB soit prêt"""
    log.info(f"Attente de MongoDB sur {host}:{port}...")
    for i in range(max_retries):
        try:
            client = MongoClient(f"mongodb://admin:admin123@{host}:{port}/", serverSelectionTimeoutMS=1000)
            client.admin.command('ping')
            log.info("✅ MongoDB prêt")
            client.close()
            return True
        except ConnectionFailure:
            log.info(f"  Tentative {i+1}/{max_retries}...")
            time.sleep(2)
    log.error("❌ MongoDB non disponible")
    return False


def init_enterprises():
    """Injecte les entreprises initiales"""
    repo = EnterpriseRepository()
    
    # Les entreprises à injecter
    companies = [
        {"enterprise_number": "0836157420", "name": "Apple Retail Belgium", "status": "Active", "sector": "Commerce"},
        {"enterprise_number": "0878065378", "name": "Google Belgium", "status": "Active", "sector": "Tech"},
        {"enterprise_number": "0203430576", "name": "SNCB", "status": "Active", "sector": "Transport"},
        {"enterprise_number": "0477470187", "name": "Proximus", "status": "Active", "sector": "Telecom"},
        {"enterprise_number": "0202206162", "name": "Belfius Bank", "status": "Active", "sector": "Finance"},
        {"enterprise_number": "0403435176", "name": "KBC Bank", "status": "Active", "sector": "Finance"},
        {"enterprise_number": "0475324804", "name": "Colruyt Group", "status": "Active", "sector": "Distribution"},
        {"enterprise_number": "0403458646", "name": "Delhaize", "status": "Active", "sector": "Distribution"},
    ]
    
    inserted = 0
    for company in companies:
        if repo.insert_or_update(company):
            inserted += 1
    
    log.info(f"✅ {inserted} entreprises injectées")
    return inserted


def init_state_db():
    """Initialise la State DB"""
    repo = StateRepository()
    
    # Vérifier que la collection existe
    with repo._get_connection() as db:
        # Créer un index si nécessaire
        db.downloads.create_index([
            ("enterprise_number", 1),
            ("source", 1),
            ("deposit_id", 1)
        ], unique=True)
    
    log.info("✅ State DB initialisée")
    return True


def main():
    """Script principal"""
    log.info("🚀 Initialisation MongoDB...")
    
    # Attendre MongoDB
    if not wait_for_mongodb():
        sys.exit(1)
    
    # Initialiser les entreprises
    init_enterprises()
    
    # Initialiser la State DB
    init_state_db()
    
    log.info("✅ Initialisation terminée !")
    
    # Afficher les stats
    enterprise_repo = EnterpriseRepository()
    state_repo = StateRepository()
    
    enterprises = enterprise_repo.get_all_active()
    stats = state_repo.get_download_stats()
    
    log.info(f"\n📊 Statistiques:")
    log.info(f"  - Entreprises: {len(enterprises)}")
    log.info(f"  - Téléchargements: {stats}")


if __name__ == "__main__":
    main()