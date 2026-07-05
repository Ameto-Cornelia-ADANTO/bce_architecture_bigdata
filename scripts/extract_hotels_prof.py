from pymongo import MongoClient
import csv
from pathlib import Path

client = MongoClient('mongodb://mongo:27017/')
db = client.bce_db

HOTEL_NACE_CODES = ['55100', '55201', '55202', '55203', '55204', '55209', '55300', '55400', '55900']
EXCLUDED_FORMS = ['110', '114', '116', '117', '301', '302', '303', '310', '320', '325', '330', '340', '350', '400', '411', '412', '413', '414', '415', '416', '417', '418', '419', '420']

print("📊 Filtrage hôtelier avec les consignes du prof...")

# Vérifier si activities_only existe
if 'activities_only' not in db.list_collection_names():
    print('❌ activities_only n\'existe pas, création...')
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
            activities[en].append({'NaceCode': nace, 'Classification': classif})
    print(f'✅ {len(activities)} entreprises avec activités')
    batch = []
    for en, acts in activities.items():
        batch.append({'enterprise_number': en, 'activities': acts})
        if len(batch) >= 5000:
            db.activities_only.insert_many(batch)
            batch = []
    if batch:
        db.activities_only.insert_many(batch)
    print(f'✅ activities_only créée: {db.activities_only.count_documents({})} documents')

# Récupérer les hôtels
hotel_ens = set()
for doc in db.activities_only.find():
    for act in doc.get('activities', []):
        if act.get('Classification') == 'MAIN' and act.get('NaceCode') in HOTEL_NACE_CODES:
            hotel_ens.add(doc.get('enterprise_number'))
            break
print(f'🏨 {len(hotel_ens)} entreprises avec NACE hôtelier (MAIN)')

# Récupérer les infos depuis Silver
silver_docs = {}
for doc in db.enterprise_silver.find({}, {'enterprise_number': 1, 'status': 1, 'type_of_enterprise': 1, 'juridical_form': 1, 'name': 1}):
    silver_docs[doc.get('enterprise_number')] = doc

# Appliquer les filtres
hotels = []
for en in hotel_ens:
    ent = silver_docs.get(en)
    if not ent:
        continue
    if ent.get('status') != 'AC':
        continue
    if ent.get('type_of_enterprise') != 2:
        continue
    jf = str(ent.get('juridical_form', '')).strip()
    if '.' in jf:
        jf = jf.split('.')[0]
    if jf in EXCLUDED_FORMS:
        continue
    ent['is_hotel'] = True
    ent['hotel_match'] = 'prof_filters'
    hotels.append(ent)

# Insérer
if 'hotels_target' in db.list_collection_names():
    db.hotels_target.drop()
    print('🗑️ Ancienne hotels_target supprimée')

if hotels:
    db.hotels_target.insert_many(hotels)
    print(f'✅ {len(hotels)} hôtels insérés dans hotels_target')
else:
    print('❌ Aucun hôtel trouvé')

total = db.hotels_target.count_documents({})
print(f'🏨 Total: {total} hôtels')
print('📌 Résultat attendu: ~4908 hôtels')
