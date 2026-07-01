"""
DAG d'ingestion Bronze NBB
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import logging
import sys

sys.path.append('/opt/airflow/scripts/scrapers')
from nbb_scraper_v3 import NBBScraperV3

log = logging.getLogger(__name__)

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scrape_nbb_batch(**context):
    """Scrape un lot d'entreprises NBB"""
    scraper = NBBScraperV3()
    
    # Pour le test, prendre 10 entreprises
    enterprises = scraper.get_enterprises(limit=10)
    log.info(f"📊 {len(enterprises)} entreprises à scraper")
    
    results = []
    for e in enterprises:
        try:
            count = scraper.process_enterprise(e)
            results.append({
                'enterprise': e['enterprise_number'],
                'deposits': count
            })
            log.info(f"  ✅ {e['enterprise_number']}: {count} dépôts")
        except Exception as err:
            log.error(f"  ❌ {e['enterprise_number']}: {err}")
    
    return results

def check_state_stats(**context):
    """Affiche les statistiques de la State DB"""
    from pymongo import MongoClient
    client = MongoClient('mongodb://mongo:27017/')
    db = client.state_db
    
    total = db.downloads.count_documents({})
    done = db.downloads.count_documents({'status': 'done'})
    pending = db.downloads.count_documents({'status': 'pending'})
    error = db.downloads.count_documents({'status': 'error'})
    
    log.info(f"📊 State DB: Total={total}, Done={done}, Pending={pending}, Error={error}")
    client.close()
    return {'total': total, 'done': done, 'pending': pending, 'error': error}

with DAG(
    'nbb_bronze_pipeline',
    default_args=default_args,
    description='Pipeline d\'ingestion Bronze NBB',
    schedule_interval='@daily',
    catchup=False,
    tags=['nbb', 'bronze', 'ingestion'],
    max_active_runs=1,
) as dag:
    
    start = DummyOperator(task_id='start')
    
    check_state = PythonOperator(
        task_id='check_state_stats',
        python_callable=check_state_stats,
    )
    
    scrape = PythonOperator(
        task_id='scrape_nbb_batch',
        python_callable=scrape_nbb_batch,
    )
    
    end = DummyOperator(task_id='end')
    
    start >> check_state >> scrape >> end
