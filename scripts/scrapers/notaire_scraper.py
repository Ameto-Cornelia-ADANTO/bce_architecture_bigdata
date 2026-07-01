"""
Scraper Notaire adapté pour Airflow
"""

import json
import time
import requests
from pathlib import Path
from typing import List, Dict, Optional, Tuple
import logging
from datetime import datetime
from playwright.sync_api import sync_playwright

log = logging.getLogger(__name__)

BASE = "https://statuts.notaire.be/stapor_v1"
COOKIE_FILE = Path("/tmp/notaire_cookies.json")
NO_NOTAIRE_FORMS = {"009", "017", "018", "025", "026", "027", "051", "052"}


class NotaireScraper:
    """Scraper pour les statuts notariés"""
    
    def __init__(self, hdfs_base_path: str = "/bronze/notaire"):
        self.hdfs_base_path = hdfs_base_path
        self.session = self._get_session()
    
    def _fetch_cookies_via_playwright(self) -> List[Dict]:
        """Récupère les cookies via Playwright"""
        log.info("Ouverture Chrome pour renouveler les cookies...")
        with sync_playwright() as p:
            try:
                browser = p.chromium.launch(headless=True)  # Headless pour Airflow
            except Exception:
                log.warning("Fallback sur Chromium headless")
                browser = p.chromium.launch(headless=True)
            
            ctx = browser.new_context(
                locale="fr-BE",
                user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
            )
            page = ctx.new_page()
            page.add_init_script(
                "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
            )
            
            page.goto("https://statuts.notaire.be/", wait_until="load", timeout=20000)
            page.wait_for_timeout(2000)
            
            page.goto(
                f"{BASE}/enterprise/0836157420/statutes?enterpriseNumber=0836157420&statuteStart=0&statuteCount=5",
                wait_until="load", timeout=30000
            )
            
            # Attendre les cookies spécifiques
            for i in range(40):
                names = {c["name"] for c in ctx.cookies()}
                if "OClmoOot" in names and "Lyp1CWKh" in names:
                    log.info(f"Cookies OK ({i * 500}ms)")
                    break
                page.wait_for_timeout(500)
            
            cookies = ctx.cookies()
            browser.close()
            return cookies
    
    def _get_session(self) -> requests.Session:
        """Récupère une session valide avec cookies"""
        session = requests.Session()
        session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "fr-BE,fr;q=0.9,en;q=0.8",
        })
        
        # Charger ou récupérer les cookies
        cookies = []
        if COOKIE_FILE.exists():
            try:
                cookies = json.loads(COOKIE_FILE.read_text())
                # Tester si valides
                test_session = requests.Session()
                for c in cookies:
                    test_session.cookies.set(c["name"], c["value"], domain=c["domain"])
                r = test_session.get(
                    f"{BASE}/api/enterprises/0836157420/statutes",
                    params={"offset": 0, "limit": 1},
                    timeout=10
                )
                if "application/json" in r.headers.get("content-type", ""):
                    for c in cookies:
                        session.cookies.set(c["name"], c["value"], domain=c["domain"])
                    log.info("Session cookies OK depuis cache")
                    return session
            except Exception as e:
                log.warning(f"Cookies invalides: {e}")
        
        # Récupérer de nouveaux cookies
        cookies = self._fetch_cookies_via_playwright()
        COOKIE_FILE.parent.mkdir(parents=True, exist_ok=True)
        COOKIE_FILE.write_text(json.dumps(cookies, indent=2))
        
        for c in cookies:
            session.cookies.set(c["name"], c["value"], domain=c["domain"])
        
        return session
    
    def get_statutes(self, enterprise_number: str) -> List[Dict]:
        """Récupère les statuts d'une entreprise"""
        url = f"{BASE}/api/enterprises/{enterprise_number}/statutes"
        self.session.headers["Referer"] = f"{BASE}/enterprise/{enterprise_number}/statutes"
        
        all_statutes = []
        offset = 0
        page_size = 20
        
        while True:
            try:
                r = self.session.get(
                    url,
                    params={"deedDate": "", "offset": offset, "limit": page_size},
                    timeout=15
                )
                r.raise_for_status()
                
                if "application/json" not in r.headers.get("content-type", ""):
                    log.error(f"Réponse non-JSON pour {enterprise_number}")
                    break
                
                data = r.json()
                batch = data.get("statutes", [])
                total = data.get("totalItems", 0)
                all_statutes.extend(batch)
                
                if not batch or len(all_statutes) >= total:
                    break
                offset += page_size
                time.sleep(0.3)
            except Exception as e:
                log.error(f"Erreur get_statutes {enterprise_number}: {e}")
                break
        
        return [s for s in all_statutes if s.get("documentStatus") == "DONE"]
    
    def download_pdf(self, enterprise_number: str, statute: Dict) -> Optional[Tuple[bytes, Dict]]:
        """Télécharge le PDF d'un statut"""
        doc_id = statute["documentId"]
        url = f"{BASE}/api/enterprises/{enterprise_number}/statutes/non-certified/{doc_id}"
        
        try:
            r = self.session.get(url, timeout=30)
            if r.status_code == 404:
                return None, None
            r.raise_for_status()
            
            if "pdf" not in r.headers.get("content-type", "") and len(r.content) < 1000:
                return None, None
            
            metadata = {
                "size": len(r.content),
                "content_type": r.headers.get("content-type"),
                "downloaded_at": datetime.now().isoformat(),
                "deed_date": statute.get("deedDate"),
                "title": statute.get("documentTitle")
            }
            return r.content, metadata
        except Exception as e:
            log.error(f"Erreur download_pdf {doc_id}: {e}")
            return None, None
    
    def process_enterprise(self, enterprise_number: str, state_repo) -> List[Dict]:
        """Traite une entreprise : récupère tous les statuts non encore téléchargés"""
        results = []
        statutes = self.get_statutes(enterprise_number)
        
        for statute in statutes:
            doc_id = statute["documentId"]
            deed_date = statute.get("deedDate", "unknown").replace("-", "")
            source = "notaire"
            
            if state_repo.is_downloaded(enterprise_number, doc_id, source):
                log.info(f"Déjà téléchargé: {enterprise_number}/{doc_id}")
                continue
            
            pdf_content, pdf_meta = self.download_pdf(enterprise_number, statute)
            if pdf_content:
                hdfs_path = f"{self.hdfs_base_path}/{enterprise_number}/{deed_date}/{doc_id}.pdf"
                tmp_path = Path(f"/tmp/hdfs_staging/{enterprise_number}/{deed_date}")
                tmp_path.mkdir(parents=True, exist_ok=True)
                (tmp_path / f"{doc_id}.pdf").write_bytes(pdf_content)
                
                state_repo.mark_downloaded(
                    enterprise_number, doc_id,
                    hdfs_path,
                    {"type": "pdf", "source": "notaire", **pdf_meta}
                )
                results.append({"type": "pdf", "doc_id": doc_id, "hdfs_path": hdfs_path})
            
            time.sleep(0.3)
        
        return results