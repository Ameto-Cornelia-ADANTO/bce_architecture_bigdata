"""
DAG d'injection des entreprises BCE (version stable)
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
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

def seed_enterprises():
    """Injecte les entreprises de base dans MongoDB"""
    import pymongo
    from pymongo import MongoClient
    
    try:
        client = MongoClient(
            "mongodb://admin:admin123@mongodb:27017/",
            serverSelectionTimeoutMS=5000
        )
        db = client.bce_db
        
        client.admin.command('ping')
        log.info("✅ Connexion MongoDB OK")
        
        companies = [
            {"enterprise_number": "0836157420", "name": "Apple Retail Belgium", "status": "Active", "sector": "Retail"},
            {"enterprise_number": "0878065378", "name": "Google Belgium", "status": "Active", "sector": "Tech"},
            {"enterprise_number": "0203430576", "name": "SNCB", "status": "Active", "sector": "Transport"},
            {"enterprise_number": "0477470187", "name": "Proximus", "status": "Active", "sector": "Telecom"},
            {"enterprise_number": "0202206162", "name": "Belfius Bank", "status": "Active", "sector": "Finance"},
            {"enterprise_number": "0403435176", "name": "KBC Bank", "status": "Active", "sector": "Finance"},
            {"enterprise_number": "0475324804", "name": "Colruyt Group", "status": "Active", "sector": "Retail"},
            {"enterprise_number": "0403458646", "name": "Delhaize", "status": "Active", "sector": "Retail"},
        ]
        
        inserted = 0
        for company in companies:
            now = datetime.now()
            company['inserted_at'] = now
            company['updated_at'] = now
            
            result = db.enterprises.update_one(
                {"enterprise_number": company["enterprise_number"]},
                {"$set": company},
                upsert=True
            )
            if result.upserted_id or result.modified_count:
                inserted += 1
        
        total = db.enterprises.count_documents({"status": "Active"})
        log.info(f"✅ {inserted} entreprises insérées (total: {total})")
        client.close()
        return {"inserted": inserted, "total": total}
        
    except Exception as e:
        log.error(f"❌ Erreur: {e}")
        raise

def check_mongodb():
    """Vérifie que MongoDB est accessible"""
    from pymongo import MongoClient
    
    try:
        client = MongoClient(
            "mongodb://admin:admin123@mongodb:27017/",
            serverSelectionTimeoutMS=5000
        )
        client.admin.command('ping')
        log.info("✅ MongoDB accessible")
        client.close()
        return True
    except Exception as e:
        log.error(f"❌ MongoDB inaccessible: {e}")
        raise

with DAG(
    'bce_enterprise_injection',
    default_args=default_args,
    description='Injecte les entreprises belges dans MongoDB',
    schedule_interval='@weekly',
    catchup=False,
    tags=['bce', 'injection', 'mongodb'],
    max_active_runs=1,
) as dag:
    
    start = DummyOperator(task_id='start')
    check_db = PythonOperator(task_id='check_mongodb', python_callable=check_mongodb)
    inject = PythonOperator(task_id='inject_enterprises', python_callable=seed_enterprises)
    end = DummyOperator(task_id='end')
    
    start >> check_db >> inject >> end
