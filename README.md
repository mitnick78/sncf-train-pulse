# 🚆 SNCF Train Pulse

Pipeline de données end-to-end sur la ponctualité des TGV SNCF.

## Stack technique
- **Spark** — nettoyage et transformation des données
- **Airflow** — orchestration du pipeline
- **MinIO** — stockage datalake (équivalent AWS S3)
- **PostgreSQL** — base de données
- **DBT** — transformations SQL et modélisation
- **Streamlit** — dashboard de visualisation
- **Docker** — containerisation de l'ensemble

## Données
Dataset open data SNCF : régularité mensuelle des TGV (2018-2025)
Source : [ressources.data.sncf.com](https://ressources.data.sncf.com)

## Lancement
```bash
docker compose up -d
```

## Accès aux interfaces
| Service | URL |
|---------|-----|
| Airflow | http://localhost:8080 |
| Spark UI | http://localhost:8090 |
| MinIO | http://localhost:9001 |
| Streamlit | http://localhost:8501 |
| pgAdmin | http://localhost:5050 |