# DataFlow — Data Engineering Portfolio

DataFlow est une plateforme de données end-to-end simulant une infrastructure e-commerce moderne, utilisant une architecture **Medallion (Bronze/Silver/Gold)**.

## 🏗️ Architecture Technique
- **Orchestration :** Apache Airflow
- **Traitement :** Apache Spark (PySpark)
- **Transformation :** dbt Core
- **Storage/DW :** PostgreSQL 15
- **Qualité :** Great Expectations
- **Infrastructure :** Docker Compose

## 🚀 Démarrage Rapide

1. Cloner le repo : `git clone https://github.com/votre-username/dataflow-portfolio.git`
2. Configurer `.env` : `cp .env.example .env`
3. Lancer la stack : `make up`
4. Générer les données : `make generate-data`
5. Exécuter les pipelines : `make dbt-run`

## 📁 Structure du projet
- `airflow/` : DAGs et plugins.
- `dbt/` : Modèles SQL de transformation.
- `spark/` : Jobs de traitement distribué.
- `ingestion/` : Connecteurs et loaders (Bronze).
- `quality/` : Validations Great Expectations.
- `infrastructure/` : Docker Compose et init scripts.

---
*Projet réalisé pour un portfolio Data Engineering.*
