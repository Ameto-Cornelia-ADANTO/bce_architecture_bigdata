from pymongo import MongoClient
from hdfs import InsecureClient
import csv
import io
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(levelname)-8s %(message)s')
log = logging.getLogger(__name__)

MONGO_URI = 'mongodb://mongo:27017'
MONGO_DB = 'bce_db'
GOLD_COLL = 'hotel_gold'
HDFS_URL = 'http://namenode:9870'
HDFS_USER = 'root'

def get_hdfs_client():
    return InsecureClient(HDFS_URL, user=HDFS_USER)

def read_hdfs_file(client, path):
    with client.read(path) as reader:
        return reader.read().decode('utf-8')

def parse_metadata(content):
    data = {}
    reader = csv.reader(io.StringIO(content), delimiter=',')
    for row in reader:
        if len(row) >= 2:
            key = row[0].strip().strip('"')
            value = row[1].strip().strip('"')
            data[key] = value
    return data

def build_gold_from_metadata():
    log.info('Construction du Gold Layer (metadonnees)...')
    
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    state_db = db.state_db
    gold_collection = db[GOLD_COLL]
    gold_collection.create_index('enterprise_number', unique=True)
    
    hdfs = get_hdfs_client()
    
    enterprises = state_db.distinct('enterprise_number', {
        'source': 'nbb_hotels',
        'status': 'done'
    })
    
    log.info(f'{len(enterprises)} entreprises a traiter')
    
    processed = 0
    for en in enterprises:
        try:
            years_data = []
            path = f'/bronze/nbb/{en}'
            
            try:
                years = hdfs.list(path)
            except:
                continue
            
            for year in years:
                if not str(year).isdigit():
                    continue
                
                csv_path = f'{path}/{year}/csv/'
                try:
                    csv_files = hdfs.list(csv_path)
                    for csv_file in csv_files:
                        if csv_file.endswith('.csv'):
                            full_path = f'{csv_path}{csv_file}'
                            content = read_hdfs_file(hdfs, full_path)
                            metadata = parse_metadata(content)
                            
                            year_data = {
                                'year': int(year),
                                'deposit_type': metadata.get('Deposit type', ''),
                                'language': metadata.get('Language', ''),
                                'currency': metadata.get('Currency', ''),
                                'model_code': metadata.get('Model code', ''),
                                'accounting_period_start': metadata.get('Accounting period start date', ''),
                                'accounting_period_end': metadata.get('Accounting period end date', ''),
                                'general_assembly_date': metadata.get('General assembly date', ''),
                                'liquidation_flag': metadata.get('Liquidation flag', ''),
                                'correction_flag': metadata.get('Correction flag', '')
                            }
                            years_data.append(year_data)
                except:
                    continue
            
            if years_data:
                gold_doc = {
                    'enterprise_number': en,
                    'years': years_data,
                    'schema_type': 'metadata',
                    'last_updated': datetime.utcnow().isoformat()
                }
                
                gold_collection.update_one(
                    {'enterprise_number': en},
                    {'$set': gold_doc},
                    upsert=True
                )
                processed += 1
                if processed % 100 == 0:
                    log.info(f'  {processed} entreprises traitees')
                    
        except Exception as e:
            log.error(f'Erreur pour {en}: {e}')
    
    log.info(f'Gold Layer terminee: {processed} entreprises')
    client.close()

if __name__ == '__main__':
    build_gold_from_metadata()
