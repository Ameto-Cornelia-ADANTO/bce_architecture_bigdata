"""
DAG de test pour vérifier qu'Airflow fonctionne
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging

log = logging.getLogger(__name__)

default_args = {
    'owner': 'test',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def hello():
    log.info("🌍 Hello World from Airflow!")
    log.info(f"⏰ Time: {datetime.now()}")

with DAG(
    'test_dag',
    default_args=default_args,
    description='DAG de test',
    schedule_interval='@once',
    catchup=False,
    tags=['test'],
) as dag:
    
    hello_task = PythonOperator(
        task_id='hello_world',
        python_callable=hello,
    )
    
    hello_task