import csv
import io
import logging
from datetime import datetime
from hdfs import InsecureClient
from pymongo import MongoClient

logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(levelname)-8s %(message)s')
log = logging.getLogger(__name__)

MONGO_URI = 'mongodb://mongo:27017'
MONGO_DB = 'bce_db'
GOLD_COLL = 'hotel_gold'
HDFS_URL = 'http://namenode:9870'
HDFS_USER = 'root'

def get_hdfs_client():
    return InsecureClient(HDFS_URL, user=HDFS_USER)

def parse_csv_content(content, year):
    values = {}
    reader = csv.reader(io.StringIO(content), delimiter=';')
    for row in reader:
        if len(row) >= 2:
            code = row[0].strip()
            value = row[1].strip()
            if code and value:
                try:
                    values[code] = float(value.replace(',', '.'))
                except:
                    pass
    
    # Mapping PCMN
    ca = values.get('70', 0)
    achats = values.get('60', 0)
    variation = values.get('71', 0)
    ebit = values.get('9901', 0)
    rn = values.get('9904', 0)
    tresorerie = values.get('54', 0) + values.get('55', 0)
    df = values.get('17', 0) + values.get('43', 0)
    fp = sum([values.get(str(i), 0) for i in range(10, 16)])
    capital = values.get('100', 0)
    
    marge_brute = ca - achats + variation
    
    return {
        'year': year,
        'chiffre_affaires': ca,
        'achats': achats,
        'variation_stocks': variation,
        'ebit': ebit,
        'resultat_net': rn,
        'tresorerie': tresorerie,
        'dettes_financieres': df,
        'fonds_propres': fp,
        'capital_souscrit': capital,
        'ratios': {
            'marge_brute': marge_brute,
            'marge_nette': (rn / ca * 100) if ca else 0,
            'roe': (rn / fp * 100) if fp else 0,
            'liquidite': (tresorerie / df) if df else 0,
            'taux_endettement': (df / fp * 100) if fp else 0
        }
    }

def build_gold_layer():
    log.info('🚀 Construction de la couche Gold...')
    
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    state_db = db.state_db
    gold_collection = db[GOLD_COLL]
    gold_collection.create_index('enterprise_number', unique=True)
    
    hdfs = get_hdfs_client()
    
    # Récupérer les entreprises depuis StateDB
    enterprises = state_db.distinct('enterprise_number', {
        'source': 'nbb_hotels',
        'status': 'done'
    })
    
    log.info(f'🏨 {len(enterprises)} entreprises à traiter')
    
    processed = 0
    for en in enterprises[:10]:  # Tester sur 10 entreprises
        try:
            years_data = []
            
            # Chemin HDFS
            path = f'/bronze/nbb/{en}'
            
            try:
                # Lister les années
                years = hdfs.list(path)
                log.info(f'📁 {en}: {years}')
                
                for year in years:
                    if not str(year).isdigit():
                        continue
                    
                    csv_path = f'{path}/{year}/csv/'
                    try:
                        csv_files = hdfs.list(csv_path)
                        for csv_file in csv_files:
                            if csv_file.endswith('.csv'):
                                log.info(f'  📄 Lecture {csv_path}{csv_file}')
                                content = hdfs.read(f'{csv_path}{csv_file}').decode('utf-8')
                                parsed = parse_csv_content(content, int(year))
                                years_data.append(parsed)
                    except Exception as e:
                        log.warning(f'  ⚠️ Pas de CSV pour {en}/{year}: {e}')
                        
            except Exception as e:
                log.warning(f'⚠️ Dossier {en} introuvable: {e}')
                continue
            
            if years_data:
                gold_doc = {
                    'enterprise_number': en,
                    'years': years_data,
                    'schema_type': 'full',
                    'last_updated': datetime.utcnow().isoformat()
                }
                
                gold_collection.update_one(
                    {'enterprise_number': en},
                    {'': gold_doc},
                    upsert=True
                )
                processed += 1
                log.info(f'✅ {en}: {len(years_data)} années traitées')
                
        except Exception as e:
            log.error(f'❌ Erreur {en}: {e}')
    
    log.info(f'✅ Gold Layer terminée: {processed} entreprises')
    client.close()

if __name__ == '__main__':
    build_gold_layer()
