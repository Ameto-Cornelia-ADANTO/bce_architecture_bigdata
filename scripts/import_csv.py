"""
Import des entreprises depuis un CSV vers MongoDB
"""
import pandas as pd
from pymongo import MongoClient
from datetime import datetime
import logging
import sys

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

def import_csv():
    csv_path = "/opt/airflow/data/entreprises.csv"
    log.info(f"📂 Lecture: {csv_path}")
    
    try:
        # Lecture du CSV
        df = pd.read_csv(csv_path)
        log.info(f"📊 {len(df)} lignes lues")
        
        # Connexion MongoDB
        client = MongoClient("mongodb://mongo:27017/")
        db = client.bce_db
        
        # Convertir en dictionnaires
        records = df.to_dict('records')
        
        inserted = 0
        errors = 0
        
        for i, record in enumerate(records):
            # S'assurer que enterprise_number existe
            if 'enterprise_number' not in record:
                log.warning(f"⚠️ Ligne {i}: pas de enterprise_number")
                continue
                
            record['enterprise_number'] = str(record['enterprise_number']).strip()
            record['inserted_at'] = datetime.now()
            record['updated_at'] = datetime.now()
            
            try:
                db.enterprises.update_one(
                    {"enterprise_number": record["enterprise_number"]},
                    {"$set": record},
                    upsert=True
                )
                inserted += 1
                if inserted % 10000 == 0:
                    log.info(f"  ✅ {inserted} entreprises importées...")
            except Exception as e:
                errors += 1
                if errors < 10:  # Limiter les logs d'erreur
                    log.error(f"  ❌ Erreur ligne {i}: {e}")
        
        total = db.enterprises.count_documents({})
        log.info(f"✅ Import terminé: {inserted} insérées, {errors} erreurs, total: {total}")
        client.close()
        
    except FileNotFoundError:
        log.error(f"❌ Fichier non trouvé: {csv_path}")
        log.info("📌 Place le fichier dans data/entreprises.csv")
    except Exception as e:
        log.error(f"❌ Erreur: {e}")

if __name__ == "__main__":
    import_csv()
