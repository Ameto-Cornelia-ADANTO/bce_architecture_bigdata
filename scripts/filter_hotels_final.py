from pymongo import MongoClient

client = MongoClient('mongodb://mongo:27017/')
db = client.bce_db

HOTEL_NACE_CODES = ['55100', '55201', '55202', '55203', '55204', '55209', '55300', '55400', '55900']

EXCLUDED_FORMS = [
    '110', '114', '116', '117',
    '301', '302', '303',
    '310', '320', '325', '330', '340', '350',
    '400', '411', '412', '413', '414', '415', '416', '417', '418', '419', '420'
]

print('📊 Application de TOUS les filtres du prof...')

# Convertir les formes exclues en nombres (car JuridicalForm est stocké comme float)
excluded_nums = []
for f in EXCLUDED_FORMS:
    try:
        excluded_nums.append(float(f))
    except:
        excluded_nums.append(f)

print(f'  - Status: AC')
print(f'  - TypeOfEnterprise: 2')
print(f'  - Classification: MAIN')
print(f'  - NaceCode: 9 codes hôteliers')
print(f'  - Formes exclues: {len(excluded_nums)} formes')

# Appliquer TOUS les filtres
hotels = list(db.enterprise_silver_rich.find({
    'Status': 'AC',
    'TypeOfEnterprise': 2,
    'JuridicalForm': {'$nin': excluded_nums},
    'activities': {
        '$elemMatch': {
            'Classification': 'MAIN',
            'NaceCode': {'$in': HOTEL_NACE_CODES}
        }
    }
}, {'EnterpriseNumber': 1, 'name': 1}))

print(f'\n🏨 Résultat: {len(hotels)} hôtels avec TOUS les filtres du prof')

# Supprimer l'ancienne collection
if 'hotels_target' in db.list_collection_names():
    db.hotels_target.drop()
    print('🗑️ Ancienne hotels_target supprimée')

# Insérer les hôtels
if hotels:
    for h in hotels:
        h['is_hotel'] = True
        h['hotel_match'] = 'prof_all_filters'
    db.hotels_target.insert_many(hotels)
    print(f'✅ {len(hotels)} hôtels insérés dans hotels_target')
else:
    print('❌ Aucun hôtel trouvé')

# Afficher quelques exemples
print('\n📌 Exemples:')
for h in hotels[:5]:
    print(f'  - {h.get("EnterpriseNumber")} | {h.get("name", "Inconnu")}')
