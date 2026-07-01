"""
DAG d'ingestion des données brutes NBB vers Bronze HDFS
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import logging
import sys

sys.path.append('/opt/airflow/scripts')
from scrapers.nbb_scraper_v2 import NBBScraperV2
from state_manager import StateManager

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

def scrape_nbb_enterprises(**context):
    """Scrape toutes les entreprises actives"""
    scraper = NBBScraperV2()
    enterprises = scraper.get_enterprises()
    
    results = []
    for enterprise in enterprises:
        try:
            count = scraper.process_enterprise(enterprise)
            results.append({
                "enterprise_number": enterprise["enterprise_number"],
                "name": enterprise.get("name"),
                "deposits": count
            })
        except Exception as e:
            log.error(f"Erreur pour {enterprise['enterprise_number']}: {e}")
    
    log.info(f"✅ {len(results)} entreprises traitées")
    return results

def check_state_stats(**context):
    """Affiche les statistiques de la State DB"""
    state = StateManager()
    stats = state.get_stats()
    log.info(f"📊 Statistiques State DB: {stats}")
    return stats

with DAG(
    'nbb_bronze_ingestion',
    default_args=default_args,
    description='Ingestion des données brutes NBB vers Bronze HDFS',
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
        task_id='scrape_nbb_enterprises',
        python_callable=scrape_nbb_enterprises,
    )
    end = DummyOperator(task_id='end')
    
    start >> check_state >> scrape >> end
