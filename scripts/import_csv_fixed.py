"""
Import CSV avec correction pour le format exact
"""
import pandas as pd
from pymongo import MongoClient
from datetime import datetime
import logging
import re

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

def clean_enterprise_number(value):
    """Nettoie le numéro d'entreprise"""
    if pd.isna(value):
        return None
    # Enlever les points et espaces
    value = str(value).strip()
    value = value.replace('.', '')
    value = value.replace(' ', '')
    # S'assurer qu'il commence par 0 si nécessaire
    if value and not value.startswith('0') and len(value) == 9:
        value = '0' + value
    return value

def import_csv_fixed():
    csv_path = "/opt/airflow/data/entreprises.csv"
    log.info(f"📂 Lecture: {csv_path}")
    
    try:
        # Lecture du CSV avec gestion des guillemets
        df = pd.read_csv(csv_path, quotechar='"')
        
        log.info(f"📊 Colonnes détectées: {list(df.columns)}")
        log.info(f"📊 {len(df)} lignes lues")
        
        # Nettoyer les noms de colonnes (enlever les guillemets)
        df.columns = [col.strip('"') for col in df.columns]
        log.info(f"📊 Colonnes nettoyées: {list(df.columns)}")
        
        # Vérifier les colonnes disponibles
        if 'EnterpriseNumber' not in df.columns:
            log.error(f"❌ Colonne 'EnterpriseNumber' non trouvée")
            log.info(f"📌 Colonnes disponibles: {list(df.columns)}")
            return
        
        # Connexion MongoDB
        client = MongoClient("mongodb://mongo:27017/")
        db = client.bce_db
        
        inserted = 0
        errors = 0
        skipped = 0
        
        for idx, row in df.iterrows():
            # Récupérer le numéro d'entreprise
            raw_number = row.get('EnterpriseNumber')
            enterprise_number = clean_enterprise_number(raw_number)
            
            if not enterprise_number:
                skipped += 1
                continue
            
            # Créer le document
            doc = {
                "enterprise_number": enterprise_number,
                "status": row.get('Status', ''),
                "juridical_situation": row.get('JuridicalSituation', ''),
                "type_of_enterprise": row.get('TypeOfEnterprise', ''),
                "juridical_form": row.get('JuridicalForm', ''),
                "juridical_form_cac": row.get('JuridicalFormCAC', ''),
                "start_date": row.get('StartDate', ''),
                "inserted_at": datetime.now(),
                "updated_at": datetime.now(),
                "source": "csv_import"
            }
            
            # Ajouter d'autres colonnes si elles existent
            for col in df.columns:
                if col not in ['EnterpriseNumber', 'Status', 'JuridicalSituation', 
                               'TypeOfEnterprise', 'JuridicalForm', 'JuridicalFormCAC', 
                               'StartDate']:
                    doc[col.lower()] = row.get(col)
            
            try:
                db.enterprises.update_one(
                    {"enterprise_number": enterprise_number},
                    {"$set": doc},
                    upsert=True
                )
                inserted += 1
                if inserted % 10000 == 0:
                    log.info(f"  ✅ {inserted} entreprises importées...")
            except Exception as e:
                errors += 1
                if errors < 10:
                    log.error(f"  ❌ Erreur ligne {idx}: {e}")
        
        total = db.enterprises.count_documents({})
        log.info(f"✅ Import terminé: {inserted} insérées, {errors} erreurs, {skipped} ignorées, total: {total}")
        
        # Afficher quelques exemples
        log.info("\n📌 Exemples d'entreprises importées:")
        for e in db.enterprises.find().limit(5):
            log.info(f"  - {e.get('enterprise_number')} | Status: {e.get('status')} | Date: {e.get('start_date')}")
        
        client.close()
        
    except FileNotFoundError:
        log.error(f"❌ Fichier non trouvé: {csv_path}")
        log.info("📌 Place le fichier dans data/entreprises.csv")
    except Exception as e:
        log.error(f"❌ Erreur: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    import_csv_fixed()
