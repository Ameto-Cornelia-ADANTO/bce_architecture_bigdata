import csv
from pymongo import MongoClient
from pathlib import Path

client = MongoClient('mongodb://mongo:27017/')
db = client.bce_db

if 'activities_only' in db.list_collection_names():
    db.activities_only.drop()
    print('🗑️ Ancienne activities_only supprimée')

print('📂 Lecture de activity.csv...')
path = Path('/opt/airflow/data/activity.csv')
activities = {}

with open(path, 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    
    en_col = None
    nace_col = None
    classif_col = None
    
    for col in reader.fieldnames:
        col_lower = col.lower()
        if 'enterprise' in col_lower or 'number' in col_lower:
            en_col = col
        if 'nace' in col_lower:
            nace_col = col
        if 'class' in col_lower:
            classif_col = col
    
    print(f'📌 Colonnes: {en_col}, {nace_col}, {classif_col}')
    
    for row in reader:
        en = row.get(en_col, '').strip()
        if not en:
            continue
        en = en.replace('.', '').strip()
        if not en:
            continue
        
        nace = row.get(nace_col, '').strip()
        classif = row.get(classif_col, '').strip()
        
        if en not in activities:
            activities[en] = []
        activities[en].append({
            'NaceCode': nace,
            'Classification': classif
        })

print(f'✅ {len(activities)} entreprises avec activités')

batch = []
for en, acts in activities.items():
    batch.append({'enterprise_number': en, 'activities': acts})
    if len(batch) >= 5000:
        db.activities_only.insert_many(batch)
        batch = []

if batch:
    db.activities_only.insert_many(batch)

print(f'✅ activities_only créée avec {db.activities_only.count_documents({})} documents')
