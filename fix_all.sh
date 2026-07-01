#!/bin/bash

echo "🔧 correction"
echo "=========================================="

# 1. Arrêter tout
echo "🛑 Arrêt des conteneurs..."
docker-compose down -v 2>/dev/null || true

# 2. Supprimer les conteneurs en conflit
echo "🗑️ Suppression des conteneurs..."
docker rm -f $(docker ps -aq) 2>/dev/null || true

# 3. Supprimer les volumes
echo "🧹 Nettoyage des volumes..."
docker volume prune -f 2>/dev/null || true

# 4. Supprimer les caches et logs (FORCÉ)
echo "🗑️ Suppression des caches et logs..."
sudo rm -rf logs/ dags/__pycache__/ scripts/__pycache__/ 2>/dev/null || rm -rf logs/ dags/__pycache__/ scripts/__pycache__/ 2>/dev/null

# 5. Recréer les dossiers
echo "📁 Création des dossiers..."
mkdir -p dags scripts scripts/scrapers data logs logs/scheduler logs/dag_processor

# 6. Donner les permissions (sans sudo si possible)
echo "🔧 Configuration des permissions..."
chmod -R 777 dags scripts data logs 2>/dev/null || true

# 7. Vérifier que les dossiers existent
echo "📁 Vérification des dossiers :"
ls -la | grep -E "dags|scripts|data|logs"

# 8. Démarrer
echo "🚀 Démarrage des services..."
docker-compose up -d

echo "⏳ Attente 30 secondes..."
sleep 30

echo ""
echo "📊 État des services:"
docker-compose ps

echo ""
echo "========================================="
echo "✅ TERMINÉ !"
echo "========================================="
echo ""
echo "🌐 Airflow: https://$(hostname)-8080.app.github.dev"
echo "   👤 admin / admin"