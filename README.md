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