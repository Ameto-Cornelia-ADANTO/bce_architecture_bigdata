"""
Scraper toutes les entreprises actives
"""
import sys
sys.path.insert(0, '/opt/airflow/scripts/scrapers')
from nbb_scraper_v3 import NBBScraperV3
from pymongo import MongoClient
import logging
import time

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

def scrape_all_active(limit=None):
    """Scrape toutes les entreprises actives"""
    scraper = NBBScraperV3()
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    # Récupérer toutes les entreprises actives (AC)
    query = {"status": "AC"}
    cursor = db.enterprises.find(query)
    if limit:
        cursor = cursor.limit(limit)
    
    enterprises = list(cursor)
    log.info(f"📊 {len(enterprises)} entreprises actives à scraper")
    
    results = []
    for i, e in enumerate(enterprises):
        en = e.get('enterprise_number')
        name = e.get('name', 'Inconnu')
        log.info(f"  [{i+1}/{len(enterprises)}] {en} - {name}")
        
        try:
            count = scraper.process_enterprise(e)
            results.append({'enterprise': en, 'deposits': count})
            log.info(f"    ✅ {count} dépôts traités")
        except Exception as err:
            log.error(f"    ❌ Erreur: {err}")
        
        # Pause pour éviter le rate limiting
        if i % 10 == 0:
            time.sleep(1)
    
    log.info(f"\n📊 Résumé: {len(results)} entreprises traitées")
    client.close()
    return results

if __name__ == "__main__":
    # Par défaut, scraper 100 entreprises
    import sys
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 100
    scrape_all_active(limit)
