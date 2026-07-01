"""
DAG d'injection des entreprises - Version propre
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

def inject_enterprises():
    """Injecte les entreprises dans MongoDB"""
    from pymongo import MongoClient
    import sys
    
    try:
        client = MongoClient("mongodb://mongo:27017/", serverSelectionTimeoutMS=5000)
        db = client.bce_db
        
        companies = [
            {"enterprise_number": "0203430576", "name": "SNCB", "status": "Active"},
            {"enterprise_number": "0836157420", "name": "Apple Retail Belgium", "status": "Active"},
            {"enterprise_number": "0878065378", "name": "Google Belgium", "status": "Active"},
            {"enterprise_number": "0477470187", "name": "Proximus", "status": "Active"},
            {"enterprise_number": "0202206162", "name": "Belfius Bank", "status": "Active"},
            {"enterprise_number": "0403435176", "name": "KBC Bank", "status": "Active"},
            {"enterprise_number": "0475324804", "name": "Colruyt Group", "status": "Active"},
            {"enterprise_number": "0403458646", "name": "Delhaize", "status": "Active"},
        ]
        
        inserted = 0
        now = datetime.now()
        for company in companies:
            company['inserted_at'] = now
            company['updated_at'] = now
            result = db.enterprises.update_one(
                {"enterprise_number": company["enterprise_number"]},
                {"$set": company},
                upsert=True
            )
            if result.upserted_id:
                inserted += 1
                log.info(f"✅ Inserted: {company['name']}")
        
        log.info(f"📊 {inserted} entreprises insérées")
        client.close()
        return {"inserted": inserted}
        
    except Exception as e:
        log.error(f"❌ Erreur: {e}")
        raise

with DAG(
    'bce_injection_clean',
    default_args=default_args,
    description='Injection des entreprises BCE',
    schedule_interval='@once',
    catchup=False,
    tags=['bce', 'injection'],
) as dag:
    
    start = DummyOperator(task_id='start')
    inject = PythonOperator(task_id='inject_enterprises', python_callable=inject_enterprises)
    end = DummyOperator(task_id='end')
    
    start >> inject >> end
