# BCE Big Data Pipeline

Pipeline de collecte de données des entreprises belges (BNB + Notaire)

## Architecture

- **Airflow** : Orchestration des tâches
- **MongoDB** : Stockage des entreprises et suivi des téléchargements
- **HDFS** : Stockage des fichiers bruts (PDF, CSV)
- **Tor** : Proxies pour éviter les blocages IP

## Services

| Service | Port | Accès |
|---------|------|-------|
| Airflow UI | 8080 | admin/admin |
| Mongo Express | 8081 | - |
| MongoDB | 27017 | - |
| HDFS Namenode | 9870 | - |

## Démarrage

```bash
./start.sh

### 2- INGESTION SILVER

Les fichiers CSV sont trop volumineux pour GitHub. Téléchargez-les ici :
- Placez les fichiers dans le dossier `data/`

Fichiers nécessaires :
- enterprise.csv
- activity.csv
- denomination.csv
- address.csv
- contact.csv
- establishment.csv
- meta.csv
- branch.csv
- code.csv
