"""
Fusion de tous les CSV pour créer enterprises_rich
"""
import pandas as pd
from pymongo import MongoClient
from pathlib import Path
import logging
import json

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

DATA_DIR = "/opt/airflow/data"

def load_csv(filename):
    """Charge un CSV et retourne un DataFrame"""
    path = Path(DATA_DIR) / filename
    if not path.exists():
        log.warning(f"⚠️ Fichier non trouvé: {filename}")
        return None
    df = pd.read_csv(path, dtype=str)
    log.info(f"✅ {filename}: {len(df)} lignes")
    return df

def build_enterprises_rich():
    """Fusionne tous les CSV pour créer enterprises_rich"""
    
    # 1. Charger les fichiers
    log.info("📂 Chargement des fichiers CSV...")
    
    enterprises = load_csv("enterprises.csv")
    denominations = load_csv("denomination.csv")
    addresses = load_csv("address.csv")
    activities = load_csv("activity.csv")
    contacts = load_csv("contact.csv")
    establishments = load_csv("establishment.csv")
    meta = load_csv("meta.csv")
    branches = load_csv("branch.csv")
    
    if enterprises is None:
        log.error("❌ enterprises.csv est obligatoire !")
        return
    
    # 2. Nettoyer et préparer les données
    log.info("🔧 Nettoyage des données...")
    
    # Standardiser les numéros d'entreprise
    def clean_number(x):
        if pd.isna(x):
            return None
        return str(x).replace('.', '').strip()
    
    if 'EnterpriseNumber' in enterprises.columns:
        enterprises['enterprise_number'] = enterprises['EnterpriseNumber'].apply(clean_number)
    elif 'enterprise_number' in enterprises.columns:
        enterprises['enterprise_number'] = enterprises['enterprise_number'].apply(clean_number)
    
    # 3. Fusionner les dénominations
    log.info("🔄 Fusion des dénominations...")
    if denominations is not None:
        if 'EnterpriseNumber' in denominations.columns:
            denominations['enterprise_number'] = denominations['EnterpriseNumber'].apply(clean_number)
        # Grouper les dénominations par entreprise
        denom_groups = denominations.groupby('enterprise_number').apply(
            lambda x: x.to_dict('records')
        ).to_dict()
        
        # Ajouter les dénominations aux entreprises
        def get_denominations(en):
            return denom_groups.get(en, [])
        enterprises['denominations'] = enterprises['enterprise_number'].apply(get_denominations)
    
    # 4. Fusionner les adresses
    log.info("🔄 Fusion des adresses...")
    if addresses is not None:
        if 'EnterpriseNumber' in addresses.columns:
            addresses['enterprise_number'] = addresses['EnterpriseNumber'].apply(clean_number)
        address_groups = addresses.groupby('enterprise_number').apply(
            lambda x: x.to_dict('records')
        ).to_dict()
        
        def get_addresses(en):
            return address_groups.get(en, [])
        enterprises['addresses'] = enterprises['enterprise_number'].apply(get_addresses)
    
    # 5. Fusionner les activités
    log.info("🔄 Fusion des activités...")
    if activities is not None:
        if 'EnterpriseNumber' in activities.columns:
            activities['enterprise_number'] = activities['EnterpriseNumber'].apply(clean_number)
        activity_groups = activities.groupby('enterprise_number').apply(
            lambda x: x.to_dict('records')
        ).to_dict()
        
        def get_activities(en):
            return activity_groups.get(en, [])
        enterprises['activities'] = enterprises['enterprise_number'].apply(get_activities)
    
    # 6. Fusionner les contacts
    log.info("🔄 Fusion des contacts...")
    if contacts is not None:
        if 'EnterpriseNumber' in contacts.columns:
            contacts['enterprise_number'] = contacts['EnterpriseNumber'].apply(clean_number)
        contact_groups = contacts.groupby('enterprise_number').apply(
            lambda x: x.to_dict('records')
        ).to_dict()
        
        def get_contacts(en):
            return contact_groups.get(en, [])
        enterprises['contacts'] = enterprises['enterprise_number'].apply(get_contacts)
    
    # 7. Fusionner les établissements
    log.info("🔄 Fusion des établissements...")
    if establishments is not None:
        if 'EnterpriseNumber' in establishments.columns:
            establishments['enterprise_number'] = establishments['EnterpriseNumber'].apply(clean_number)
        est_groups = establishments.groupby('enterprise_number').apply(
            lambda x: x.to_dict('records')
        ).to_dict()
        
        def get_establishments(en):
            return est_groups.get(en, [])
        enterprises['establishments'] = enterprises['enterprise_number'].apply(get_establishments)
    
    # 8. Fusionner les métadonnées
    log.info("🔄 Fusion des métadonnées...")
    if meta is not None:
        if 'EnterpriseNumber' in meta.columns:
            meta['enterprise_number'] = meta['EnterpriseNumber'].apply(clean_number)
        meta_dict = meta.set_index('enterprise_number').to_dict(orient='index')
        
        def get_meta(en):
            return meta_dict.get(en, {})
        enterprises['meta'] = enterprises['enterprise_number'].apply(get_meta)
    
    # 9. Fusionner les branches
    log.info("🔄 Fusion des branches...")
    if branches is not None:
        if 'EnterpriseNumber' in branches.columns:
            branches['enterprise_number'] = branches['EnterpriseNumber'].apply(clean_number)
        branch_groups = branches.groupby('enterprise_number').apply(
            lambda x: x.to_dict('records')
        ).to_dict()
        
        def get_branches(en):
            return branch_groups.get(en, [])
        enterprises['branches'] = enterprises['enterprise_number'].apply(get_branches)
    
    # 10. Ajouter les labels
    log.info("🏷️ Ajout des labels...")
    # Charger code.csv
    code_df = load_csv("code.csv")
    if code_df is not None:
        code_labels = {}
        for _, row in code_df.iterrows():
            category = row.get('Category', '').strip()
            code = row.get('Code', '').strip()
            desc = row.get('Description', '').strip()
            lang = row.get('Language', '').strip().upper()
            if category and code and desc and lang == 'FR':
                code_labels[(category, code)] = desc
        
        def add_labels(row):
            # Status
            status = row.get('status', '')
            if status and (status, status) in code_labels:
                row['status_label'] = code_labels.get(('Status', status))
            # JuridicalForm
            jf = row.get('juridical_form', '')
            if jf:
                row['juridical_form_label'] = code_labels.get(('JuridicalForm', jf))
            return row
        
        enterprises = enterprises.apply(add_labels, axis=1)
    
    # 11. Insérer dans MongoDB
    log.info("📤 Insertion dans MongoDB...")
    client = MongoClient('mongodb://mongo:27017/')
    db = client.bce_db
    
    # Supprimer l'ancienne collection si elle existe
    if 'enterprises_rich' in db.list_collection_names():
        db.enterprises_rich.drop()
        log.info("🗑️ Ancienne enterprises_rich supprimée")
    
    # Convertir en dictionnaires
    records = enterprises.to_dict('records')
    
    # Insérer par lots
    batch_size = 1000
    for i in range(0, len(records), batch_size):
        batch = records[i:i+batch_size]
        db.enterprises_rich.insert_many(batch)
        log.info(f"  ✅ {i+len(batch)}/{len(records)} entreprises insérées")
    
    total = db.enterprises_rich.count_documents({})
    log.info(f"✅ enterprises_rich créée avec {total} entreprises")
    
    client.close()

if __name__ == "__main__":
    build_enterprises_rich()
