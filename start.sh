#!/bin/bash

echo "🚀 ========================================="
echo "🚀 BCE Big Data Pipeline - Démarrage"
echo "🚀 ========================================="

# Créer les dossiers
echo "📁 Création des dossiers..."
mkdir -p dags scripts scripts/scrapers data logs

# Donner les permissions
echo "🔧 Configuration des permissions..."
chmod -R 777 dags scripts data logs

# Créer hadoop.env si absent
if [ ! -f hadoop.env ]; then
  echo "📝 Création de hadoop.env..."
  cat > hadoop.env << 'EOF'
CORE_CONF_fs_defaultFS=hdfs://namenode:9000
HDFS_CONF_dfs_namenode_name_dir=file:///hadoop/dfs/name
HDFS_CONF_dfs_datanode_data_dir=file:///hadoop/dfs/data
HDFS_CONF_dfs_replication=1
HDFS_CONF_dfs_webhdfs_enabled=true
EOF
fi

# Créer __init__.py dans dags et scripts
touch dags/__init__.py scripts/__init__.py scripts/scrapers/__init__.py

# Arrêter et nettoyer
echo "🧹 Nettoyage des conteneurs existants..."
docker-compose down -v 2>/dev/null || true

# Démarrer
echo "🚀 Démarrage des services..."
docker-compose up -d

echo "⏳ Attente 30 secondes pour le démarrage..."
sleep 30

# Vérifier
echo ""
echo "📊 État des services:"
docker-compose ps

echo ""
echo "📋 Logs d'Airflow (dernières lignes):"
docker logs airflow_webserver --tail=20 2>/dev/null || echo "  ⏳ Airflow en cours de démarrage..."

echo ""
echo "========================================="
echo "✅ INFRASTRUCTURE PRÊTE !"
echo "========================================="
echo ""
echo "🌐 Accès aux services:"
echo "  - Airflow UI: https://$(hostname)-8080.app.github.dev"
echo "    👤 Login: admin / admin"
echo "  - Mongo Express: https://$(hostname)-8081.app.github.dev"
echo "  - MongoDB: mongodb://localhost:27017"
echo "  - HDFS Namenode: https://$(hostname)-9870.app.github.dev"
echo ""
echo "📌 Commandes utiles:"
echo "  - Voir les logs: docker-compose logs -f"
echo "  - Arrêter: docker-compose down"
echo "  - Redémarrer: docker-compose restart"
echo "========================================="