"""
Scraper NBB avec gestion d'état
"""
import time
import requests
from pathlib import Path
from datetime import datetime
import logging
import sys

# Ajouter le chemin pour importer StateManager
sys.path.append('/opt/airflow/scripts')
from state_manager import StateManager

log = logging.getLogger(__name__)

BASE = "https://consult.cbso.nbb.be/api"
TMP_PDFS = Path("/tmp/pdfs")
TMP_PDFS.mkdir(parents=True, exist_ok=True)

class NBBScraperV2:
    """Scraper NBB avec State DB"""
    
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json, text/plain, */*"
        })
        self.state = StateManager()
    
    def get_enterprises(self):
        """Récupère les entreprises depuis MongoDB"""
        client = MongoClient("mongodb://mongo:27017/")
        db = client.bce_db
        return list(db.enterprises.find({"status": "Active"}))
    
    def get_deposits(self, enterprise_number):
        """Récupère les dépôts d'une entreprise"""
        url = f"{BASE}/rs-consult/published-deposits?page=0&size=50&enterpriseNumber={enterprise_number}"
        try:
            r = self.session.get(url, timeout=30)
            r.raise_for_status()
            return r.json().get("content", [])
        except Exception as e:
            log.error(f"Erreur get_deposits {enterprise_number}: {e}")
            return []
    
    def download_csv(self, deposit_id):
        """Télécharge un CSV"""
        url = f"{BASE}/external/broker/public/deposits/consult/csv/{deposit_id}"
        try:
            r = self.session.get(url, timeout=30)
            r.raise_for_status()
            return r.text
        except Exception as e:
            log.error(f"Erreur download_csv {deposit_id}: {e}")
            return None
    
    def download_pdf(self, deposit_id):
        """Télécharge un PDF"""
        url = f"{BASE}/external/broker/public/deposits/pdf/{deposit_id}"
        try:
            r = self.session.get(url, timeout=30)
            r.raise_for_status()
            return r.content
        except Exception as e:
            log.error(f"Erreur download_pdf {deposit_id}: {e}")
            return None
    
    def save_to_hdfs(self, content, path, is_binary=False):
        """Sauvegarde vers HDFS (simulé pour l'instant)"""
        # Pour l'instant, sauvegarde locale
        local_path = Path(f"/tmp/hdfs_staging/{path}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if is_binary:
            local_path.write_bytes(content)
        else:
            local_path.write_text(content, encoding='utf-8')
        return f"hdfs://namenode:9000/{path}"
    
    def process_enterprise(self, enterprise):
        """Traite une entreprise complète"""
        enterprise_number = enterprise["enterprise_number"]
        name = enterprise.get("name", "Unknown")
        log.info(f"🔄 Traitement: {name} ({enterprise_number})")
        
        # Récupérer les dépôts
        deposits = self.get_deposits(enterprise_number)
        log.info(f"  📊 {len(deposits)} dépôts trouvés")
        
        for deposit in deposits:
            deposit_id = deposit["id"]
            year = deposit.get("periodEndDateYear", "unknown")
            reference = deposit.get("reference", "unknown")
            
            # 1. Vérifier si déjà téléchargé
            if self.state.is_downloaded(enterprise_number, deposit_id, "nbb"):
                log.info(f"  ⏭️ Skip {year} - déjà téléchargé")
                continue
            
            # 2. Marquer comme en attente
            self.state.mark_pending(
                enterprise_number, deposit_id, "nbb",
                {"year": year, "reference": reference, "name": name}
            )
            
            # 3. Télécharger le CSV
            log.info(f"  📥 Téléchargement CSV {year}...")
            csv_content = self.download_csv(deposit_id)
            if csv_content:
                csv_path = f"bronze/nbb/{enterprise_number}/{year}/csv/{deposit_id}.csv"
                hdfs_path = self.save_to_hdfs(csv_content, csv_path)
                self.state.mark_done(
                    enterprise_number, deposit_id,
                    hdfs_path,
                    {"type": "csv", "year": year, "size": len(csv_content)}
                )
                log.info(f"  ✅ CSV téléchargé: {csv_path}")
            
            # 4. Télécharger le PDF
            log.info(f"  📥 Téléchargement PDF {year}...")
            pdf_content = self.download_pdf(deposit_id)
            if pdf_content:
                pdf_path = f"bronze/nbb/{enterprise_number}/{year}/pdf/{deposit_id}.pdf"
                hdfs_path = self.save_to_hdfs(pdf_content, pdf_path, is_binary=True)
                # Mise à jour du statut (ou nouveau marquage)
                self.state.mark_done(
                    enterprise_number, deposit_id,
                    hdfs_path,
                    {"type": "pdf", "year": year, "size": len(pdf_content)}
                )
                log.info(f"  ✅ PDF téléchargé: {pdf_path}")
            
            time.sleep(0.5)  # Rate limiting
        
        return len(deposits)

if __name__ == "__main__":
    # Test
    logging.basicConfig(level=logging.INFO)
    scraper = NBBScraperV2()
    enterprises = scraper.get_enterprises()
    for e in enterprises[:3]:  # Tester avec 3 entreprises max
        scraper.process_enterprise(e)