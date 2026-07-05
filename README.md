# Pipeline Big Data — Entreprises hôtelières belges (BCE)

Pipeline de données de bout en bout : de l'open data **BCE** (Banque-Carrefour des Entreprises) et des dépôts financiers **NBB** (Banque Nationale de Belgique) jusqu'à une fiche d'analyse financière consultable via une API et un frontend web.

## Sommaire

- [Vue d'ensemble](#vue-densemble)
- [Architecture](#architecture)
- [Stack technique](#stack-technique)
- [Structure du projet](#structure-du-projet)
- [Installation](#installation)
- [Utilisation](#utilisation)
- [Détail des couches](#détail-des-couches)
- [API](#api)
- [Limites connues](#limites-connues)

## Vue d'ensemble

Le pipeline part de **1 951 678 entreprises belges** (open data BCE) et suit ce chemin :

1. **Filtrage** du secteur hôtelier via les codes NACE (55100, 55201, 55204, 55300, 55400) → **8 452 hôtels** identifiés
2. **Scraping** des dépôts financiers annuels 2021-2025 sur l'API de la BNB, avec rotation sur 3 proxies Tor pour gérer le rate limiting
3. **Stockage brut** des dépôts (CSV structurés) sur HDFS
4. **Parsing des codes comptables PCMN** (chiffre d'affaires, résultat net, fonds propres, etc.) et calcul des ratios financiers
5. **Exposition** via une API FastAPI et un frontend web permettant de rechercher un hôtel et de consulter sa fiche financière complète

Résultat : **2 710 hôtels** avec au moins un exercice financier exploitable.

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                   AIRFLOW (orchestration)                    │
├─────────────┬─────────────┬─────────────┬─────────────────────┤
│   BRONZE    │   SILVER    │    GOLD     │      FRONTEND       │
│  (MongoDB)  │  (MongoDB)  │  (MongoDB)  │   HTML / JS + API    │
├─────────────┴─────────────┴─────────────┼─────────────────────┤
│         HDFS (dépôts NBB bruts)         │   FastAPI (8083)     │
└──────────────────────────────────────────┴─────────────────────┘
        │
        ▼
   Tor (x3) → scraping API NBB (rate limiting)
```

- **Bronze → Silver → Gold** : stockés dans MongoDB (`bce_db`)
- **Dépôts NBB bruts** : stockés sur HDFS, au format `/bronze/nbb/{numero_bce}/{annee}/csv/{reference}.csv`
- **State DB** : collection MongoDB dédiée au suivi du scraping (`pending` / `in_progress` / `done` / `error`)

## Stack technique

| Composant | Technologie |
|---|---|
| Orchestration | Apache Airflow 2.9.3 |
| Base de données | MongoDB 7 |
| Stockage distribué | HDFS (Hadoop 3.2.1) |
| Scraping | Python, `requests`, proxies Tor |
| API | FastAPI + Uvicorn |
| Frontend | HTML / JavaScript (vanilla, sans framework) |
| Conteneurisation | Docker Compose |
| Génération PDF | fpdf2 |

## Structure du projet

```
.
├── dags/                          # DAGs Airflow
│   ├── gold_layer_dag.py          # Construction de la couche Gold
│   └── ...
├── scripts/
│   ├── api/                       # API FastAPI
│   │   └── app.py
│   ├── gold/                      # Parsing PCMN + calcul des ratios
│   │   └── build_gold_v3.py
│   ├── scrapers/                  # Scraping NBB
│   ├── state_manager.py           # Suivi StateDB
│   └── build_silver_official.py   # Construction de la couche Silver
├── frontend/
│   └── index.html                 # Interface de recherche et fiche hôtel
├── docker-compose.yml
├── .env                           # Dépendances Python additionnelles (Airflow)
└── README.md
```

## Installation

Prérequis : Docker et Docker Compose installés (fonctionne aussi dans un GitHub Codespace).

```bash
git clone <url-du-repo>
cd bce_architecture_bigdata
docker compose up -d
```

Au premier démarrage, laisse ~1 minute aux conteneurs Hadoop/MongoDB pour s'initialiser complètement.

### Lancer l'API

L'API n'est pas démarrée automatiquement par `docker compose` ; elle tourne dans le conteneur `airflow_webserver` :

```bash
docker exec -d airflow_webserver bash -c \
  "python3 -m uvicorn scripts.api.app:app --host 0.0.0.0 --port 8083 --app-dir /opt/airflow > /tmp/uvicorn.log 2>&1"
```

### Lancer le frontend

```bash
cd frontend
python3 -m http.server 5173 --bind 0.0.0.0
```

## Utilisation

| Service | Port | URL locale |
|---|---|---|
| Frontend | 5173 | http://localhost:5173 |
| API FastAPI | 8083 | http://localhost:8083 |
| Airflow | 8080 | http://localhost:8080 |
| Mongo Express | 8081 | http://localhost:8081 |
| HDFS NameNode UI | 9870 | http://localhost:9870 |

Sur GitHub Codespaces, ces ports doivent être configurés en visibilité **publique** dans l'onglet **Ports** de VS Code pour être accessibles depuis un navigateur externe.

## Détail des couches

### Bronze
Import direct du fichier CSV BCE (`enterprise.csv`) dans MongoDB, sans transformation. Collection `enterprises`.

### Silver
Nettoyage et enrichissement à partir de Bronze :
- Normalisation des dates (`DD-MM-YYYY` → `YYYY-MM-DD`)
- Traduction des codes (statut, forme juridique) en français via le référentiel `code.csv`
- Déduplication des activités NACE
- Enrichissement de l'adresse et du nom à partir des en-têtes des dépôts NBB

Collection `enterprise_silver`.

### Gold
Parsing des codes comptables PCMN dans les dépôts NBB bruts (format `"code","valeur"`), avec une logique de priorité par champ pour éviter le double-comptage entre un code agrégé (ex. `10/15`) et ses sous-codes détaillés (ex. `13`, `14`, `15`).

Indicateurs calculés par exercice : chiffre d'affaires, achats, marge brute, EBIT, résultat net, trésorerie, dettes financières, fonds propres, capital souscrit, ainsi que 4 ratios (marge nette, ROE, ratio de liquidité, taux d'endettement).

Collection `hotel_gold`.

## API

| Endpoint | Description |
|---|---|
| `GET /api/stats` | Statistiques globales (nombre d'entreprises, nombre d'hôtels avec données Gold) |
| `GET /api/search?q=...` | Recherche par numéro BCE ou nom d'entreprise |
| `GET /api/enterprise/{numero}` | Fiche complète (identité, adresse, activités, historique financier) |
| `GET /api/enterprise/{numero}/document/{annee}/pdf` | Rapport PDF généré pour un exercice donné |

## Limites connues

- **Pas de PDF officiel NBB stocké** : seuls les dépôts CSV structurés sont archivés sur HDFS. Le PDF téléchargeable est généré à partir des données extraites, ce n'est pas le document officiel déposé par l'entreprise.
- **Activités NACE et nombre d'employés** : ces champs ne sont pas systématiquement renseignés pour toutes les entreprises, le fichier source `activity.csv` du BCE n'ayant pas été intégré dans la couche Bronze.
- **Éléments exceptionnels non filtrés** : certains résultats nets incluent des produits/charges exceptionnels (ex. réévaluations d'actifs), qui peuvent fortement distordre les ratios de rentabilité par rapport à l'activité opérationnelle réelle (voir l'EBIT pour un indicateur plus stable).
- **Pas de Spark** : malgré la présence de `pandas`/`pyspark` dans les dépendances, le parsing Gold est implémenté en Python pur (volume de données ne justifiant pas Spark pour ce périmètre).