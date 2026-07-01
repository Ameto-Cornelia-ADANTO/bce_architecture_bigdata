"""
DAG de scraping NBB par lots
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging
from pymongo import MongoClient

log = logging.getLogger(__name__)

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

def scrape_batch(**context):
    """Scrape un lot d'entreprises"""
    from scrapers.nbb_scraper_v2 import NBBScraperV2
    
    # Récupérer le numéro du batch depuis la tâche
    batch_size = 100
    batch_number = context['ti'].xcom_pull(task_ids='get_batch_number') or 0
    
    # Récupérer les entreprises du batch
    client = MongoClient("mongodb://mongo:27017/")
    db = client.bce_db
    
    enterprises = list(db.enterprises.find(
        {"status": "AC"}
    ).skip(batch_number * batch_size).limit(batch_size))
    
    log.info(f"📊 Batch {batch_number}: {len(enterprises)} entreprises")
    
    if not enterprises:
        return {"batch": batch_number, "done": True}
    
    # Scraper chaque entreprise
    scraper = NBBScraperV2()
    results = []
    for e in enterprises:
        try:
            count = scraper.process_enterprise(e)
            results.append({"en": e["enterprise_number"], "deposits": count})
        except Exception as err:
            log.error(f"❌ Erreur {e['enterprise_number']}: {err}")
    
    client.close()
    
    # Passer au batch suivant
    context['ti'].xcom_push(key='batch_number', value=batch_number + 1)
    
    return {"batch": batch_number, "processed": len(results), "done": False}

def get_batch_number(**context):
    """Initialise le numéro de batch"""
    return 0

with DAG(
    'nbb_scrape_batch',
    default_args=default_args,
    description='Scraping NBB par lots de 100 entreprises',
    schedule_interval='@hourly',
    catchup=False,
    tags=['nbb', 'scraping', 'batch'],
    max_active_runs=1,
) as dag:
    
    init_batch = PythonOperator(
        task_id='get_batch_number',
        python_callable=get_batch_number,
    )
    
    scrape = PythonOperator(
        task_id='scrape_batch',
        python_callable=scrape_batch,
    )
    
    init_batch >> scrape
