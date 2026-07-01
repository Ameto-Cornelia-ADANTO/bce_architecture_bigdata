#!/bin/bash
# Script d'installation pour GitHub Codespace

set -e

echo "🚀 Initialisation du projet BCE Data Pipeline..."

# Couleurs pour l'affichage
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Vérifier que nous sommes dans Codespace
if [ -z "$CODESPACES" ]; then
    echo -e "${YELLOW}⚠️  Attention: Ce script est optimisé pour GitHub Codespace${NC}"
fi

# Étape 1: Création des dossiers
echo -e "${BLUE}📁 Création de la structure des dossiers...${NC}"
mkdir -p dags scripts/scrapers config tmp/hdfs_staging tmp/pdfs tmp/notaire logs

# Étape 2: Installation des dépendances Python
echo -e "${BLUE}🐍 Installation des dépendances Python...${NC}"
pip install --upgrade pip
pip install -r requirements.txt

# Étape 3: Installation de Playwright
echo -e "${BLUE}🎭 Installation de Playwright...${NC}"
playwright install chromium
playwright install-deps

# Étape 4: Configuration des variables d'environnement
echo -e "${BLUE}🔧 Configuration de l'environnement...${NC}"
if [ ! -f .env ]; then
    cp .env.example .env
    echo -e "${GREEN}✅ Fichier .env créé${NC}"
fi

# Étape 5: Démarrer Docker Compose (si docker est disponible)
if command -v docker &> /dev/null; then
    echo -e "${BLUE}🐳 Démarrage des conteneurs Docker...${NC}"
    docker-compose up -d
    echo -e "${GREEN}✅ Conteneurs démarrés${NC}"
else
    echo -e "${YELLOW}⚠️  Docker non disponible, lancement en mode local${NC}"
fi

# Étape 6: Initialiser MongoDB
echo -e "${BLUE}📊 Initialisation de MongoDB...${NC}"
sleep 10  # Attendre que MongoDB démarre

python scripts/init_mongodb.py

# Étape 7: Configurer Airflow
echo -e "${BLUE}⚡ Configuration d'Airflow...${NC}"
if [ -d "/opt/airflow" ]; then
    # Mode Docker
    docker exec airflow_init airflow db init
    docker exec airflow_init airflow users create \
        --username admin \
        --password admin \
        --firstname Admin \
        --lastname User \
        --role Admin \
        --email admin@example.com
else
    # Mode local
    export AIRFLOW_HOME=./airflow_home
    mkdir -p $AIRFLOW_HOME
    airflow db init
    airflow users create \
        --username admin \
        --password admin \
        --firstname Admin \
        --lastname User \
        --role Admin \
        --email admin@example.com
fi

echo -e "${GREEN}✅ Installation terminée !${NC}"
echo ""
echo -e "${YELLOW}📌 Pour démarrer Airflow:${NC}"
echo "  docker-compose up -d   (si Docker)"
echo "  ou"
echo "  airflow webserver &    (mode local)"
echo "  airflow scheduler &"
echo ""
echo -e "${GREEN}🌐 Accès:${NC}"
echo "  - Airflow UI: http://localhost:8080 (admin/admin)"
echo "  - MongoDB: mongodb://admin:admin123@localhost:27017/"
echo "  - MongoDB State: mongodb://admin:admin123@localhost:27018/"