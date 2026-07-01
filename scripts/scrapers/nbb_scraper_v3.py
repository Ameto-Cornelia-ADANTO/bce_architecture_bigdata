"""
Scraper NBB avec session et cookies - Version fonctionnelle
"""
import time
import requests
from pathlib import Path
from datetime import datetime
import logging
import sys

sys.path.append('/opt/airflow/scripts')
from state_manager import StateManager

log = logging.getLogger(__name__)

BASE = "https://consult.cbso.nbb.be"
TMP_PDFS = Path("/tmp/pdfs")
TMP_PDFS.mkdir(parents=True, exist_ok=True)

class NBBScraperV3:
    """Scraper NBB avec session et State DB"""
    
    def __init__(self):
        self.session = self._create_session()
        self.state = StateManager()
    
    def _create_session(self):
        """Crée une session avec cookies"""
        session = requests.Session()
        session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'application/json, text/plain, */*',
            'Accept-Language': 'en-US,en;q=0.9',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-origin'
        })
        return session
    
    def _establish_session(self, enterprise_number):
        """Établit les cookies de session pour une entreprise"""
        try:
            page_url = f"{BASE}/consult-enterprise/{enterprise_number}"
            self.session.headers.update({"Referer": page_url})
            r = self.session.get(page_url, timeout=30)
            return r.status_code == 200
        except Exception as e:
            log.error(f"Erreur établissement session {enterprise_number}: {e}")
            return False
    
    def get_enterprises(self, limit=None):
        """Récupère les entreprises depuis MongoDB"""
        from pymongo import MongoClient
        client = MongoClient("mongodb://mongo:27017/")
        db = client.bce_db
        cursor = db.enterprises.find({"status": "AC"})
        if limit:
            cursor = cursor.limit(limit)
        return list(cursor)
    
    def get_deposits(self, enterprise_number):
        """Récupère les dépôts d'une entreprise"""
        # Établir la session
        if not self._establish_session(enterprise_number):
            log.error(f"Impossible d'établir la session pour {enterprise_number}")
            return []
        
        # Appel API
        url = f"{BASE}/api/rs-consult/published-deposits"
        params = {
            'page': 0,
            'size': 50,
            'enterpriseNumber': enterprise_number,
            'sort': 'periodEndDate,desc'
        }
        
        try:
            r = self.session.get(url, params=params, timeout=30)
            if r.status_code == 200:
                data = r.json()
                return data.get("content", [])
            else:
                log.error(f"Erreur API {enterprise_number}: {r.status_code}")
                return []
        except Exception as e:
            log.error(f"Erreur get_deposits {enterprise_number}: {e}")
            return []
    
    def download_csv(self, deposit_id):
        """Télécharge un CSV"""
        url = f"{BASE}/api/external/broker/public/deposits/consult/csv/{deposit_id}"
        try:
            r = self.session.get(url, timeout=30)
            r.raise_for_status()
            return r.text
        except Exception as e:
            log.error(f"Erreur download_csv {deposit_id}: {e}")
            return None
    
    def download_pdf(self, deposit_id):
        """Télécharge un PDF"""
        url = f"{BASE}/api/external/broker/public/deposits/pdf/{deposit_id}"
        try:
            r = self.session.get(url, timeout=30)
            r.raise_for_status()
            return r.content
        except Exception as e:
            log.error(f"Erreur download_pdf {deposit_id}: {e}")
            return None
    
    def save_to_hdfs(self, content, path, is_binary=False):
        """Sauvegarde vers HDFS (staging local)"""
        local_path = Path(f"/tmp/hdfs_staging/{path}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if is_binary:
            local_path.write_bytes(content)
        else:
            local_path.write_text(content, encoding='utf-8')
        return f"hdfs://namenode:9000/{path}"
    
    def process_enterprise(self, enterprise):
        """Traite une entreprise"""
        enterprise_number = enterprise["enterprise_number"]
        name = enterprise.get("name", "Unknown")
        log.info(f"🔄 Traitement: {name} ({enterprise_number})")
        
        deposits = self.get_deposits(enterprise_number)
        log.info(f"  📊 {len(deposits)} dépôts trouvés")
        
        for deposit in deposits:
            deposit_id = deposit["id"]
            year = deposit.get("periodEndDateYear", "unknown")
            
            if self.state.is_downloaded(enterprise_number, deposit_id, "nbb"):
                log.info(f"  ⏭️ Skip {year} - déjà téléchargé")
                continue
            
            # CSV
            csv_content = self.download_csv(deposit_id)
            if csv_content:
                csv_path = f"bronze/nbb/{enterprise_number}/{year}/csv/{deposit_id}.csv"
                hdfs_path = self.save_to_hdfs(csv_content, csv_path)
                self.state.mark_done(
                    enterprise_number, deposit_id,
                    hdfs_path,
                    {"type": "csv", "year": year, "size": len(csv_content)}
                )
                log.info(f"  ✅ CSV téléchargé")
            
            # PDF
            pdf_content = self.download_pdf(deposit_id)
            if pdf_content:
                pdf_path = f"bronze/nbb/{enterprise_number}/{year}/pdf/{deposit_id}.pdf"
                hdfs_path = self.save_to_hdfs(pdf_content, pdf_path, is_binary=True)
                self.state.mark_done(
                    enterprise_number, deposit_id,
                    hdfs_path,
                    {"type": "pdf", "year": year, "size": len(pdf_content)}
                )
                log.info(f"  ✅ PDF téléchargé")
            
            time.sleep(0.5)
        
        return len(deposits)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    scraper = NBBScraperV3()
    enterprises = scraper.get_enterprises(limit=3)
    for e in enterprises:
        scraper.process_enterprise(e)
