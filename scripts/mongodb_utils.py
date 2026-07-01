"""
Utils pour la connexion et manipulation MongoDB
Version complète avec gestion de contexte
"""

from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError, ConnectionFailure
from datetime import datetime
from typing import Optional, Dict, List, Any
import logging
import os

log = logging.getLogger(__name__)


class MongoDBConnection:
    """Gestionnaire de connexion MongoDB avec contexte"""
    
    def __init__(self, connection_string: str, db_name: str):
        self.connection_string = connection_string
        self.db_name = db_name
        self.client = None
        self.db = None
    
    def __enter__(self):
        self.client = MongoClient(self.connection_string)
        self.db = self.client[self.db_name]
        return self.db
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            self.client.close()


class EnterpriseRepository:
    """Repository pour les entreprises"""
    
    def __init__(self):
        # Utiliser les variables d'environnement ou les defaults
        host = os.getenv('MONGO_HOST', 'mongodb')
        port = os.getenv('MONGO_PORT', '27017')
        user = os.getenv('MONGO_USER', 'admin')
        password = os.getenv('MONGO_PASSWORD', 'admin123')
        
        self.conn_string = f"mongodb://{user}:{password}@{host}:{port}/"
        self.db_name = "bce_db"
    
    def _get_connection(self):
        return MongoDBConnection(self.conn_string, self.db_name)
    
    def get_all_active(self, limit: Optional[int] = None) -> List[Dict]:
        """Récupère toutes les entreprises actives"""
        with self._get_connection() as db:
            query = {"status": "Active"}
            cursor = db.enterprises.find(query)
            if limit:
                cursor = cursor.limit(limit)
            return list(cursor)
    
    def get_all(self, limit: Optional[int] = None) -> List[Dict]:
        """Récupère toutes les entreprises"""
        with self._get_connection() as db:
            cursor = db.enterprises.find({})
            if limit:
                cursor = cursor.limit(limit)
            return list(cursor)
    
    def get_by_number(self, enterprise_number: str) -> Optional[Dict]:
        """Récupère une entreprise par son numéro BCE"""
        with self._get_connection() as db:
            return db.enterprises.find_one({"enterprise_number": enterprise_number})
    
    def get_by_name(self, name: str, fuzzy: bool = False) -> List[Dict]:
        """Récupère des entreprises par nom"""
        with self._get_connection() as db:
            if fuzzy:
                query = {"name": {"$regex": name, "$options": "i"}}
            else:
                query = {"name": name}
            return list(db.enterprises.find(query))
    
    def insert_or_update(self, enterprise: Dict) -> bool:
        """Insère ou met à jour une entreprise"""
        with self._get_connection() as db:
            try:
                enterprise['updated_at'] = datetime.now()
                if 'inserted_at' not in enterprise:
                    enterprise['inserted_at'] = datetime.now()
                
                db.enterprises.update_one(
                    {"enterprise_number": enterprise["enterprise_number"]},
                    {"$set": enterprise},
                    upsert=True
                )
                return True
            except Exception as e:
                log.error(f"Erreur insertion entreprise: {e}")
                return False
    
    def bulk_insert(self, enterprises: List[Dict]) -> int:
        """Insertion en masse avec skip des doublons"""
        inserted = 0
        with self._get_connection() as db:
            for ent in enterprises:
                try:
                    ent['inserted_at'] = datetime.now()
                    ent['updated_at'] = datetime.now()
                    db.enterprises.insert_one(ent)
                    inserted += 1
                except DuplicateKeyError:
                    log.debug(f"Entreprise {ent.get('enterprise_number')} déjà existante")
                except Exception as e:
                    log.error(f"Erreur insertion {ent.get('enterprise_number')}: {e}")
        return inserted
    
    def update_status(self, enterprise_number: str, status: str) -> bool:
        """Met à jour le statut d'une entreprise"""
        with self._get_connection() as db:
            try:
                db.enterprises.update_one(
                    {"enterprise_number": enterprise_number},
                    {"$set": {"status": status, "updated_at": datetime.now()}}
                )
                return True
            except Exception as e:
                log.error(f"Erreur update status: {e}")
                return False
    
    def delete(self, enterprise_number: str) -> bool:
        """Supprime une entreprise"""
        with self._get_connection() as db:
            try:
                db.enterprises.delete_one({"enterprise_number": enterprise_number})
                return True
            except Exception as e:
                log.error(f"Erreur delete: {e}")
                return False


class StateRepository:
    """Repository pour le suivi des téléchargements"""
    
    def __init__(self):
        host = os.getenv('MONGO_STATE_HOST', 'mongodb-state')
        port = os.getenv('MONGO_STATE_PORT', '27017')
        user = os.getenv('MONGO_USER', 'admin')
        password = os.getenv('MONGO_PASSWORD', 'admin123')
        
        self.conn_string = f"mongodb://{user}:{password}@{host}:{port}/"
        self.db_name = "state_db"
    
    def _get_connection(self):
        return MongoDBConnection(self.conn_string, self.db_name)
    
    def get_pending_downloads(self, source: str, limit: Optional[int] = None) -> List[Dict]:
        """Récupère les téléchargements en attente"""
        with self._get_connection() as db:
            query = {
                "source": source,
                "status": {"$in": ["pending", "error"]}
            }
            cursor = db.downloads.find(query).sort("last_updated", 1)
            if limit:
                cursor = cursor.limit(limit)
            return list(cursor)
    
    def get_by_enterprise(self, enterprise_number: str, source: Optional[str] = None) -> List[Dict]:
        """Récupère tous les téléchargements d'une entreprise"""
        with self._get_connection() as db:
            query = {"enterprise_number": enterprise_number}
            if source:
                query["source"] = source
            return list(db.downloads.find(query).sort("last_updated", -1))
    
    def mark_pending(self, enterprise_number: str, deposit_id: str, source: str, metadata: Dict = None) -> bool:
        """Marque un téléchargement comme en attente"""
        with self._get_connection() as db:
            try:
                doc = {
                    "enterprise_number": enterprise_number,
                    "deposit_id": deposit_id,
                    "source": source,
                    "status": "pending",
                    "metadata": metadata or {},
                    "created_at": datetime.now(),
                    "last_updated": datetime.now()
                }
                db.downloads.update_one(
                    {"enterprise_number": enterprise_number, "deposit_id": deposit_id, "source": source},
                    {"$set": doc},
                    upsert=True
                )
                return True
            except Exception as e:
                log.error(f"Erreur mark_pending: {e}")
                return False
    
    def mark_downloaded(self, enterprise_number: str, deposit_id: str, 
                        hdfs_path: str, metadata: Dict) -> bool:
        """Marque un fichier comme téléchargé"""
        with self._get_connection() as db:
            try:
                db.downloads.update_one(
                    {
                        "enterprise_number": enterprise_number,
                        "deposit_id": deposit_id
                    },
                    {
                        "$set": {
                            "status": "done",
                            "hdfs_path": hdfs_path,
                            "metadata": metadata,
                            "last_updated": datetime.now()
                        }
                    },
                    upsert=True
                )
                return True
            except Exception as e:
                log.error(f"Erreur mark_downloaded: {e}")
                return False
    
    def mark_error(self, enterprise_number: str, deposit_id: str, error_msg: str) -> bool:
        """Marque un téléchargement en erreur"""
        with self._get_connection() as db:
            try:
                db.downloads.update_one(
                    {
                        "enterprise_number": enterprise_number,
                        "deposit_id": deposit_id
                    },
                    {
                        "$set": {
                            "status": "error",
                            "error_message": error_msg,
                            "last_updated": datetime.now()
                        }
                    },
                    upsert=True
                )
                return True
            except Exception as e:
                log.error(f"Erreur mark_error: {e}")
                return False
    
    def is_downloaded(self, enterprise_number: str, deposit_id: str, source: str) -> bool:
        """Vérifie si un fichier a déjà été téléchargé"""
        with self._get_connection() as db:
            doc = db.downloads.find_one({
                "enterprise_number": enterprise_number,
                "deposit_id": deposit_id,
                "source": source,
                "status": "done"
            })
            return doc is not None
    
    def get_download_stats(self) -> Dict:
        """Statistiques globales des téléchargements"""
        with self._get_connection() as db:
            pipeline = [
                {"$group": {
                    "_id": "$status",
                    "count": {"$sum": 1}
                }}
            ]
            results = list(db.downloads.aggregate(pipeline))
            stats = {r["_id"]: r["count"] for r in results}
            stats["total"] = sum(stats.values())
            return stats
    
    def get_source_stats(self, source: str) -> Dict:
        """Statistiques par source"""
        with self._get_connection() as db:
            pipeline = [
                {"$match": {"source": source}},
                {"$group": {
                    "_id": "$status",
                    "count": {"$sum": 1}
                }}
            ]
            results = list(db.downloads.aggregate(pipeline))
            stats = {r["_id"]: r["count"] for r in results}
            stats["total"] = sum(stats.values())
            return stats
    
    def cleanup_errors(self, max_retries: int = 3) -> int:
        """Réinitialise les erreurs pour réessayer"""
        with self._get_connection() as db:
            try:
                result = db.downloads.update_many(
                    {
                        "status": "error",
                        "retry_count": {"$lt": max_retries}
                    },
                    {
                        "$set": {"status": "pending", "last_updated": datetime.now()},
                        "$inc": {"retry_count": 1}
                    }
                )
                return result.modified_count
            except Exception as e:
                log.error(f"Erreur cleanup_errors: {e}")
                return 0