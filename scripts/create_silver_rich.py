from pymongo import MongoClient

client = MongoClient('mongodb://mongo:27017/')
db = client.bce_db

if 'enterprise_silver_rich' in db.list_collection_names():
    db.enterprise_silver_rich.drop()
    print('🗑️ Ancienne enterprise_silver_rich supprimée')

print('📊 Création de enterprise_silver_rich...')

if 'enterprise_silver' not in db.list_collection_names():
    print('❌ enterprise_silver n existe pas')
    exit()

if 'activities_only' not in db.list_collection_names():
    print('❌ activities_only n existe pas')
    exit()

print('📂 Chargement des activités...')
activities_map = {}
for doc in db.activities_only.find({}, {'_id': 0}):
    en = doc.get('enterprise_number')
    if en:
        activities_map[en] = doc.get('activities', [])
print(f'✅ {len(activities_map)} entreprises avec activités')

print('📝 Création de enterprise_silver_rich...')
batch = []
total = 0

for doc in db.enterprise_silver.find({}, {'_id': 0}):
    en = doc.get('enterprise_number')
    doc['activities'] = activities_map.get(en, [])
    doc['EnterpriseNumber'] = en
    doc['Status'] = doc.get('status')
    doc['TypeOfEnterprise'] = doc.get('type_of_enterprise')
    doc['JuridicalForm'] = doc.get('juridical_form')
    
    batch.append(doc)
    total += 1
    
    if len(batch) >= 1000:
        db.enterprise_silver_rich.insert_many(batch)
        batch = []
        if total % 10000 == 0:
            print(f'  ✅ {total} entreprises traitées')

if batch:
    db.enterprise_silver_rich.insert_many(batch)

print(f'✅ enterprise_silver_rich créée avec {db.enterprise_silver_rich.count_documents({})} documents')
