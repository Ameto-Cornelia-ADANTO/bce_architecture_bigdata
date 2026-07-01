"""
Script direct de scraping NBB - Sans Airflow
"""
import sys
sys.path.insert(0, '/opt/airflow/scripts')
from scrapers.nbb_scraper_v2 import NBBScraperV2
from pymongo import MongoClient
import logging
import time

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)

def run_scrape(limit=10):
    """Scrape NBB directement"""
    client = MongoClient("mongodb://mongo:27017/")
    db = client.bce_db
    
    # Récupérer les entreprises (limitées pour test)
    enterprises = list(db.enterprises.find({"status": "AC"}).limit(limit))
    log.info(f"📊 {len(enterprises)} entreprises à scraper")
    
    scraper = NBBScraperV2()
    
    for i, e in enumerate(enterprises):
        en = e["enterprise_number"]
        name = e.get("name", "Inconnu")
        log.info(f"  [{i+1}/{len(enterprises)}] {en} - {name}")
        try:
            result = scraper.process_enterprise(e)
            log.info(f"    ✅ Dépôts traités: {result}")
        except Exception as err:
            log.error(f"    ❌ Erreur: {err}")
        
        time.sleep(0.5)  # Pause entre les entreprises
    
    # Afficher les stats de la State DB
    state_db = client.state_db
    log.info("📊 Statistiques State DB:")
    log.info(f"  - Total: {state_db.downloads.count_documents({})}")
    for status in ['pending', 'done', 'error']:
        count = state_db.downloads.count_documents({'status': status})
        log.info(f"  - {status}: {count}")
    
    client.close()
    log.info("✅ Scraping terminé!")

if __name__ == "__main__":
    # Par défaut, scraper 10 entreprises
    import sys
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    run_scrape(limit)
