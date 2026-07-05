import csv
import io
import logging
from datetime import datetime
from hdfs import InsecureClient
from pymongo import MongoClient
import os

logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(levelname)-8s %(message)s')
log = logging.getLogger(__name__)

MONGO_URI = 'mongodb://mongo:27017'
MONGO_DB = 'bce_db'
GOLD_COLL = 'hotel_gold'
HDFS_URL = 'http://namenode:9870'
HDFS_USER = 'root'
HDFS_BASE = '/bronze/nbb/'

PCMN_MAPPING = {
    '70': 'chiffre_affaires',
    '60': 'achats',
    '71': 'variation_stocks',
    '9901': 'ebit',
    '9904': 'resultat_net',
    '54': 'tresorerie',
    '55': 'tresorerie',
    '17': 'dettes_financieres',
    '43': 'dettes_financieres',
    '10': 'fonds_propres',
    '11': 'fonds_propres',
    '12': 'fonds_propres',
    '13': 'fonds_propres',
    '14': 'fonds_propres',
    '15': 'fonds_propres',
    '100': 'capital_souscrit'
}

def get_hdfs_client():
    return InsecureClient(HDFS_URL, user=HDFS_USER)

def parse_csv_content(content, year):
    values = {}
    reader = csv.reader(io.StringIO(content), delimiter=';')
    for row in reader:
        if len(row) >= 2:
            code = row[0].strip()
            value = row[1].strip()
            if code and value and code in PCMN_MAPPING:
                try:
                    values[code] = float(value.replace(',', '.'))
                except:
                    pass
    
    result = {
        'year': year,
        'chiffre_affaires': values.get('70', 0),
        'achats': values.get('60', 0),
        'variation_stocks': values.get('71', 0),
        'ebit': values.get('9901', 0),
        'resultat_net': values.get('9904', 0),
        'tresorerie': values.get('54', 0) + values.get('55', 0),
        'dettes_financieres': values.get('17', 0) + values.get('43', 0),
        'fonds_propres': sum([values.get(str(i), 0) for i in range(10, 16)]),
        'capital_souscrit': values.get('100', 0)
    }
    
    ca = result['chiffre_affaires']
    fp = result['fonds_propres']
    rn = result['resultat_net']
    df = result['dettes_financieres']
    treso = result['tresorerie']
    marge_brute = ca - result['achats'] + result['variation_stocks']
    
    result['ratios'] = {
        'marge_brute': marge_brute,
        'marge_nette': (rn / ca * 100) if ca else 0,
        'roe': (rn / fp * 100) if fp else 0,
        'liquidite': (treso / df) if df else 0,
        'taux_endettement': (df / fp * 100) if fp else 0
    }
    
    return result

def build_gold_layer():
    log.info('🚀 Construction de la couche Gold...')
    
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    state_db = db.state_db
    gold_collection = db[GOLD_COLL]
    gold_collection.create_index('enterprise_number', unique=True)
    
    hdfs = get_hdfs_client()
    
    # Récupérer les entreprises avec status=done
    enterprises = state_db.distinct('enterprise_number', {
        'source': 'nbb_hotels',
        'status': 'done'
    })
    
    log.info(f'🏨 {len(enterprises)} entreprises à traiter')
    
    processed = 0
    for en in enterprises:
        try:
            years_data = []
            
            # Vérifier si le dossier existe
            hotel_path = f'{HDFS_BASE}{en}'
            try:
                years = hdfs.list(hotel_path)
            except Exception as e:
                continue
            
            for year in years:
                # Vérifier si l'année est valide
                if not str(year).isdigit():
                    continue
                    
                csv_path = f'{hotel_path}/{year}/csv/'
                try:
                    csv_files = hdfs.list(csv_path)
                    for csv_file in csv_files:
                        if csv_file.endswith('.csv'):
                            content = hdfs.read(f'{csv_path}{csv_file}').decode('utf-8')
                            parsed = parse_csv_content(content, int(year))
                            years_data.append(parsed)
                except Exception as e:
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
                if processed % 100 == 0:
                    log.info(f'  ✅ {processed} entreprises traitées')
                    
        except Exception as e:
            log.error(f'Erreur pour {en}: {e}')
    
    log.info(f'✅ Gold Layer terminée: {processed} entreprises')
    client.close()

if __name__ == '__main__':
    build_gold_layer()
