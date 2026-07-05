"""
DAG Airflow pour la couche Gold
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import logging
import sys

sys.path.append('/opt/airflow/scripts/gold')
from build_gold_layer import build_gold_layer

log = logging.getLogger(__name__)

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def run_gold_layer(**context):
    log.info("🚀 Lancement de la couche Gold...")
    build_gold_layer()
    log.info("✅ Couche Gold terminée")

def check_state_stats(**context):
    from pymongo import MongoClient
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    done = db.state_db.count_documents({
        'source': 'nbb_hotels',
        'status': 'done'
    })
    pending = db.state_db.count_documents({
        'source': 'nbb_hotels',
        'status': 'pending'
    })
    
    log.info(f"📊 StateDB: Done={done}, Pending={pending}")
    client.close()
    return {'done': done, 'pending': pending}

with DAG(
    'gold_layer_build',
    default_args=default_args,
    description='Construction de la couche Gold',
    schedule_interval='@daily',
    catchup=False,
    tags=['gold', 'spark'],
) as dag:
    
    start = DummyOperator(task_id='start')
    
    check_state = PythonOperator(
        task_id='check_state_stats',
        python_callable=check_state_stats,
    )
    
    build_gold = PythonOperator(
        task_id='build_gold_layer',
        python_callable=run_gold_layer,
    )
    
    end = DummyOperator(task_id='end')
    
    start >> check_state >> build_gold >> end
