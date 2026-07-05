"""
Scraping NBB pour les hôtels (2021-2025)
Avec State DB et gestion des 429
"""
import argparse
import itertools
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from hdfs import InsecureClient
from pymongo import MongoClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
DB_NAME   = os.environ.get("MONGO_DB", "bce_db")
HDFS_URL  = os.environ.get("HDFS_URL", "http://namenode:9870")
HDFS_USER = os.environ.get("HDFS_USER", "root")

TMP_CSV = Path("/tmp/csvs")
TMP_CSV.mkdir(parents=True, exist_ok=True)

BASE = "https://consult.cbso.nbb.be/api"
BASE_HEADERS = {
    "User-Agent":     "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36",
    "Accept":         "application/json, text/plain, */*",
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
}

TARGET_YEARS    = {2021, 2022, 2023, 2024, 2025}
MAX_RETRIES_429 = 6
BACKOFF_SECONDS = 45

_tor_proxies = [p.strip() for p in os.environ.get("TOR_PROXIES", "").split(",") if p.strip()]
_proxy_cycle = itertools.cycle(_tor_proxies) if _tor_proxies else None

def next_proxy() -> dict | None:
    if not _proxy_cycle:
        return None
    proxy_url = next(_proxy_cycle)
    return {"http": proxy_url, "https": proxy_url}

def get_with_retry(session: requests.Session, url: str, **kwargs) -> requests.Response:
    for attempt in range(1, MAX_RETRIES_429 + 1):
        try:
            resp = session.get(url, timeout=30, **kwargs)
        except requests.RequestException as e:
            log.warning(f"    Erreur réseau (tentative {attempt}/{MAX_RETRIES_429}) : {e}")
            time.sleep(BACKOFF_SECONDS)
            continue

        if resp.status_code == 429:
            wait = BACKOFF_SECONDS * attempt
            log.warning(f"    429 (tentative {attempt}/{MAX_RETRIES_429}) — attente {wait}s + rotation proxy")
            proxy = next_proxy()
            if proxy:
                session.proxies.update(proxy)
            time.sleep(wait)
            continue

        return resp

    raise Exception(f"429 persistant sur {url}")

_hdfs_client = InsecureClient(HDFS_URL, user=HDFS_USER)

def upload_to_hdfs(local_path: Path, hdfs_path: str) -> bool:
    try:
        _hdfs_client.upload(hdfs_path, str(local_path), overwrite=True)
        log.info(f"    HDFS OK : {hdfs_path}")
        return True
    except Exception as e:
        log.error(f"    HDFS ERROR : {e}")
        return False

def get_hotels(db) -> list:
    return list(db.hotels_target.find({}, {"enterprise_number": 1, "name": 1}))

def init_state_db(db):
    hotels = get_hotels(db)
    log.info(f"🏨 {len(hotels)} hôtels à initialiser dans StateDB")
    
    for hotel in hotels:
        en = hotel["enterprise_number"]
        existing = db.state_db.find_one({
            "enterprise_number": en,
            "source": "nbb_hotels",
            "doc_type": "target"
        })
        if not existing:
            db.state_db.update_one(
                {"enterprise_number": en, "source": "nbb_hotels", "doc_type": "target"},
                {
                    "$set": {
                        "status": "pending",
                        "updated_at": datetime.now(timezone.utc)
                    },
                    "$setOnInsert": {
                        "first_seen_at": datetime.now(timezone.utc)
                    }
                },
                upsert=True
            )
    
    pending = db.state_db.count_documents({"source": "nbb_hotels", "status": "pending"})
    log.info(f"📊 StateDB: {pending} hôtels en attente")

def get_deposits(numero: str, session: requests.Session) -> list:
    resp = get_with_retry(
        session,
        f"{BASE}/rs-consult/published-deposits"
        f"?page=0&size=50&enterpriseNumber={numero}&sort=periodEndDate,desc",
    )
    return resp.json().get("content", [])

def select_deposits(deposits: list) -> dict:
    selected = {}
    for dep in deposits:
        year = dep.get("periodEndDateYear")
        if not year or year not in TARGET_YEARS:
            continue
        if year not in selected or dep.get("language", "") == "FR":
            selected[year] = dep
    return selected

def download_csv(numero: str, dep: dict, session: requests.Session) -> Path | None:
    year = dep["periodEndDateYear"]
    dest = TMP_CSV / numero / f"{year}.csv"
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        return dest

    url = f"{BASE}/external/broker/public/deposits/consult/csv/{dep['id']}"
    resp = get_with_retry(session, url)
    if resp.status_code == 200 and resp.content:
        dest.write_bytes(resp.content)
        log.info(f"  CSV OK  : {year} ({len(resp.content)//1024} KB)")
        return dest

    log.warning(f"  CSV ERROR : année {year}")
    return None

def is_csv_done(db, numero: str, year: int) -> bool:
    return db.state_db.find_one({
        "enterprise_number": numero,
        "source": "nbb_hotels",
        "year": year,
        "doc_type": "csv",
        "status": "done"
    }) is not None

def update_csv_state(db, numero: str, year: int, status: str, hdfs_path: str | None = None, error: str | None = None) -> None:
    db.state_db.update_one(
        {"enterprise_number": numero, "source": "nbb_hotels", "year": year, "doc_type": "csv"},
        {
            "$set": {
                "status": status,
                "hdfs_path": hdfs_path,
                "error": error,
                "updated_at": datetime.now(timezone.utc)
            },
            "$setOnInsert": {"first_seen_at": datetime.now(timezone.utc)}
        },
        upsert=True
    )

def is_enterprise_done(db, numero: str) -> bool:
    done_count = db.state_db.count_documents({
        "enterprise_number": numero,
        "source": "nbb_hotels",
        "doc_type": "csv",
        "status": "done"
    })
    return done_count >= len(TARGET_YEARS)

def mark_enterprise_done(db, numero: str, csv_count: int) -> None:
    db.state_db.update_one(
        {"enterprise_number": numero, "source": "nbb_hotels", "doc_type": "target"},
        {
            "$set": {
                "status": "done",
                "csv_count": csv_count,
                "updated_at": datetime.now(timezone.utc)
            }
        },
        upsert=True
    )

def process_hotel(db, numero: str) -> None:
    session = requests.Session()
    session.headers.update(BASE_HEADERS)
    session.headers["Referer"] = f"https://consult.cbso.nbb.be/consult-enterprise/{numero}"

    if is_enterprise_done(db, numero):
        log.info(f"  Déjà complet (5/5 CSV) — skip.")
        return

    db.state_db.update_one(
        {"enterprise_number": numero, "source": "nbb_hotels", "doc_type": "target"},
        {"$set": {"status": "in_progress", "updated_at": datetime.now(timezone.utc)}},
        upsert=True
    )

    deposits = get_deposits(numero, session)
    selected = select_deposits(deposits)

    csv_done = 0
    for year, dep in sorted(selected.items(), reverse=True):
        if is_csv_done(db, numero, year):
            csv_done += 1
            continue

        csv_path = download_csv(numero, dep, session)
        if csv_path:
            hdfs_path = f"/bronze/nbb/{numero}/{year}/csv/{dep['id']}.csv"
            if upload_to_hdfs(csv_path, hdfs_path):
                update_csv_state(db, numero, year, "done", hdfs_path=hdfs_path)
                csv_done += 1
            else:
                update_csv_state(db, numero, year, "error", error="hdfs_upload_failed")
        time.sleep(0.5)

    mark_enterprise_done(db, numero, csv_done)

def run(limit: int | None) -> None:
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    init_state_db(db)

    pending = list(db.state_db.find({
        "source": "nbb_hotels",
        "status": {"$in": ["pending", "error"]}
    }))
    
    if limit is not None:
        pending = pending[:limit]

    log.info(f"📊 {len(pending)} hôtels à scraper")

    processed = 0
    for doc in pending:
        numero = doc["enterprise_number"]
        log.info(f"\n{'='*60}\n{numero}  ({processed + 1}/{len(pending)})\n{'='*60}")
        try:
            process_hotel(db, numero)
            processed += 1
            time.sleep(1)
        except Exception as e:
            log.error(f"Erreur sur {numero} : {e}")
            db.state_db.update_one(
                {"enterprise_number": numero, "source": "nbb_hotels", "doc_type": "target"},
                {"$set": {"status": "error", "error": str(e), "updated_at": datetime.now(timezone.utc)}}
            )
            continue

    log.info(f"\n✅ Terminé : {processed} hôtels traités.")

if __name__ == "__main__":
    import sys
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else None
    run(limit)
