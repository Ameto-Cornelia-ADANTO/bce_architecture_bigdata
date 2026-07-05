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
print('  - Status: AC')
print('  - TypeOfEnterprise: 2')
print('  - Classification: MAIN')
print('  - NaceCode: 9 codes hôteliers')
print('  - Formes exclues:', len(EXCLUDED_FORMS))

# Vérifier que enterprise_silver_rich existe
if 'enterprise_silver_rich' not in db.list_collection_names():
    print('❌ enterprise_silver_rich n\'existe pas !')
    print('📌 Crée-la d\'abord avec le script create_silver_rich.py')
    exit()

excluded_nums = []
for f in EXCLUDED_FORMS:
    try:
        excluded_nums.append(float(f))
    except:
        excluded_nums.append(f)

hotel_count = db.enterprise_silver_rich.count_documents({
    'Status': 'AC',
    'TypeOfEnterprise': 2,
    'JuridicalForm': {'$nin': excluded_nums},
    'activities': {
        '$elemMatch': {
            'Classification': 'MAIN',
            'NaceCode': {'$in': HOTEL_NACE_CODES}
        }
    }
})

print(f'\n🏨 Hôtels (filtres prof): {hotel_count}')
print('📌 Résultat attendu: ~4908')
