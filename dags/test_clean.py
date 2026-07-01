"""
DAG de test - Version propre
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging

log = logging.getLogger(__name__)

default_args = {
    'owner': 'test',
    'start_date': datetime(2024, 1, 1),
}

def hello():
    log.info("🌍 Hello from Airflow!")
    print("✅ Task executed successfully!")

with DAG(
    'test_clean',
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
