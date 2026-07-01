"""
Gestionnaire d'état pour le suivi des téléchargements - Version corrigée
"""
from pymongo import MongoClient
from datetime import datetime
import logging

log = logging.getLogger(__name__)

class StateManager:
    """Gère l'état des téléchargements dans MongoDB"""
    
    def __init__(self, uri="mongodb://mongo:27017/"):
        self.client = MongoClient(uri)
        self.db = self.client.state_db
        self.collection = self.db.downloads
        
        # S'assurer que la collection existe avec l'index
        if 'downloads' not in self.db.list_collection_names():
            self.db.create_collection('downloads')
            log.info('✅ Collection downloads créée')
        
        # Créer l'index unique
        self.collection.create_index([
            ('enterprise_number', 1),
            ('deposit_id', 1),
            ('source', 1)
        ], unique=True)
        log.info('✅ Index vérifié/créé')
    
    def is_downloaded(self, enterprise_number, deposit_id, source):
        """Vérifie si un fichier a déjà été téléchargé"""
        doc = self.collection.find_one({
            "enterprise_number": enterprise_number,
            "deposit_id": deposit_id,
            "source": source,
            "status": "done"
        })
        return doc is not None
    
    def mark_pending(self, enterprise_number, deposit_id, source, metadata=None):
        """Marque un fichier comme en attente de téléchargement"""
        doc = {
            "enterprise_number": enterprise_number,
            "deposit_id": deposit_id,
            "source": source,
            "status": "pending",
            "metadata": metadata or {},
            "created_at": datetime.now(),
            "last_updated": datetime.now(),
            "retry_count": 0
        }
        try:
            self.collection.update_one(
                {"enterprise_number": enterprise_number, "deposit_id": deposit_id, "source": source},
                {"$set": doc},
                upsert=True
            )
            log.info(f"📌 Marqué pending: {enterprise_number}/{deposit_id}")
            return True
        except Exception as e:
            log.error(f"❌ Erreur mark_pending: {e}")
            return False
    
    def mark_done(self, enterprise_number, deposit_id, hdfs_path, metadata=None):
        """Marque un fichier comme téléchargé avec succès"""
        try:
            self.collection.update_one(
                {"enterprise_number": enterprise_number, "deposit_id": deposit_id},
                {"$set": {
                    "status": "done",
                    "hdfs_path": hdfs_path,
                    "metadata": metadata or {},
                    "last_updated": datetime.now()
                }}
            )
            log.info(f"✅ Marqué done: {enterprise_number}/{deposit_id}")
            return True
        except Exception as e:
            log.error(f"❌ Erreur mark_done: {e}")
            return False
    
    def mark_error(self, enterprise_number, deposit_id, error_msg):
        """Marque un fichier en erreur"""
        try:
            self.collection.update_one(
                {"enterprise_number": enterprise_number, "deposit_id": deposit_id},
                {"$set": {
                    "status": "error",
                    "error_message": error_msg,
                    "last_updated": datetime.now()
                },
                "$inc": {"retry_count": 1}}
            )
            log.error(f"❌ Erreur: {enterprise_number}/{deposit_id} - {error_msg}")
            return True
        except Exception as e:
            log.error(f"❌ Erreur mark_error: {e}")
            return False
    
    def get_pending(self, source=None, limit=100):
        """Récupère les fichiers en attente"""
        query = {"status": {"$in": ["pending", "error"]}}
        if source:
            query["source"] = source
        return list(self.collection.find(query).limit(limit))
    
    def get_stats(self):
        """Statistiques globales"""
        pipeline = [
            {"$group": {
                "_id": "$status",
                "count": {"$sum": 1}
            }}
        ]
        results = list(self.collection.aggregate(pipeline))
        stats = {r["_id"]: r["count"] for r in results}
        stats["total"] = sum(stats.values())
        return stats
