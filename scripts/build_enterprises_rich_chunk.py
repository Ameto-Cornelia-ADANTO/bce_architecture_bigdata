"""
Build enterprises_rich en traitant activity.csv par chunks de 100k lignes
"""
import pandas as pd
from pymongo import MongoClient
from pathlib import Path
import logging
import gc

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

def clean_number(x):
    if pd.isna(x):
        return None
    return str(x).replace('.', '').strip()

def build_enterprises_rich():
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    # 1. Charger enterprise.csv
    log.info("📂 Chargement de enterprise.csv...")
    enterprises = pd.read_csv('/opt/airflow/data/enterprise.csv', dtype=str, low_memory=False)
    en_col = 'EnterpriseNumber'
    enterprises['enterprise_number'] = enterprises[en_col].apply(clean_number)
    enterprises = enterprises.drop_duplicates(subset=['enterprise_number'])
    
    # Convertir en dictionnaire pour accès rapide
    enterprises_dict = {}
    for _, row in enterprises.iterrows():
        en = row['enterprise_number']
        if en:
            enterprises_dict[en] = row.to_dict()
            enterprises_dict[en]['activities'] = []
    
    log.info(f"✅ {len(enterprises_dict)} entreprises chargées")
    
    # 2. Traiter activity.csv par chunks
    log.info("📂 Traitement de activity.csv par chunks...")
    chunk_size = 100000
    total = 0
    chunk_num = 0
    
    for chunk in pd.read_csv('/opt/airflow/data/activity.csv', 
                            dtype=str, chunksize=chunk_size, low_memory=False):
        chunk_num += 1
        total += len(chunk)
        log.info(f"  📦 Chunk {chunk_num}: {len(chunk)} lignes (total: {total})")
        
        # Trouver la colonne EnterpriseNumber
        en_col = None
        for col in chunk.columns:
            if 'enterprise' in col.lower() or 'number' in col.lower():
                en_col = col
                break
        
        if en_col:
            for _, row in chunk.iterrows():
                en = clean_number(row.get(en_col, ''))
                if en and en in enterprises_dict:
                    enterprises_dict[en]['activities'].append({
                        'NaceCode': row.get('NaceCode', ''),
                        'Classification': row.get('Classification', ''),
                        'NaceVersion': row.get('NaceVersion', '')
                    })
        
        # Libérer la mémoire
        del chunk
        gc.collect()
    
    log.info(f"✅ activity.csv traité: {total} lignes")
    
    # 3. Insérer dans MongoDB
    log.info("📤 Insertion dans MongoDB...")
    if 'enterprises_rich' in db.list_collection_names():
        db.enterprises_rich.drop()
    
    records = list(enterprises_dict.values())
    batch_size = 5000
    for i in range(0, len(records), batch_size):
        batch = records[i:i+batch_size]
        db.enterprises_rich.insert_many(batch)
        log.info(f"  ✅ {i+len(batch)}/{len(records)} entreprises insérées")
    
    log.info(f"✅ enterprises_rich créée avec {len(records)} entreprises")
    client.close()

if __name__ == "__main__":
    build_enterprises_rich()
