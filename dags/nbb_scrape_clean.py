"""
DAG de scraping NBB - Version propre
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import logging

log = logging.getLogger(__name__)

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(seconds=30),
}

def scrape_nbb():
    """Scrape les données NBB"""
    from pymongo import MongoClient
    import requests
    import time
    
    log.info("🔄 Début du scraping NBB")
    
    # Récupérer les entreprises
    client = MongoClient("mongodb://mongo:27017/")
    db = client.bce_db
    enterprises = list(db.enterprises.find({"status": "Active"}))
    log.info(f"📊 {len(enterprises)} entreprises trouvées")
    
    results = []
    for e in enterprises:
        en = e["enterprise_number"]
        log.info(f"  📥 {e['name']} ({en})")
        
        # Appel API NBB
        try:
            url = f"https://consult.cbso.nbb.be/api/rs-consult/published-deposits?enterpriseNumber={en}&page=0&size=10"
            r = requests.get(url, timeout=30, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code == 200:
                data = r.json()
                count = len(data.get("content", []))
                log.info(f"    📊 {count} dépôts trouvés")
                results.append({"enterprise": en, "deposits": count})
            else:
                log.warning(f"    ❌ Erreur {r.status_code}")
        except Exception as err:
            log.error(f"    ❌ Erreur: {err}")
        
        time.sleep(0.5)
    
    log.info(f"✅ Scraping terminé: {len(results)} entreprises")
    client.close()
    return results

with DAG(
    'nbb_scrape_clean',
    default_args=default_args,
    description='Scraping NBB',
    schedule_interval='@hourly',
    catchup=False,
    tags=['nbb', 'scraping'],
) as dag:
    
    start = DummyOperator(task_id='start')
    scrape = PythonOperator(task_id='scrape_nbb', python_callable=scrape_nbb)
    end = DummyOperator(task_id='end')
    
    start >> scrape >> end
