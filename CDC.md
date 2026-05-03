# 🚀 DataFlow — End-to-End Data Engineering Pipeline

> **Portfolio project** | Demonstrates production-grade Data Engineering skills across the full data lifecycle: ingestion → processing → modeling → quality → visualization.

[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)](https://python.org)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange?logo=apachespark)](https://spark.apache.org)
[![dbt](https://img.shields.io/badge/dbt-1.7-red?logo=dbt)](https://getdbt.com)
[![Airflow](https://img.shields.io/badge/Airflow-2.8-blue?logo=apacheairflow)](https://airflow.apache.org)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)](https://docker.com)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-316192?logo=postgresql)](https://postgresql.org)
[![Great Expectations](https://img.shields.io/badge/Great%20Expectations-0.18-green)](https://greatexpectations.io)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow)](LICENSE)

---

## 📋 Table des Matières

1. [Contexte et Problématique](#1-contexte-et-problématique)
2. [Objectifs du Projet](#2-objectifs-du-projet)
3. [Architecture Globale](#3-architecture-globale)
4. [Stack Technologique](#4-stack-technologique)
5. [Sources de Données](#5-sources-de-données)
6. [Structure du Repository](#6-structure-du-repository)
7. [Pipeline ELT — Détail des Étapes](#7-pipeline-elt--détail-des-étapes)
8. [Modélisation dbt](#8-modélisation-dbt)
9. [Orchestration Airflow](#9-orchestration-airflow)
10. [Traitement Spark](#10-traitement-spark)
11. [Qualité des Données](#11-qualité-des-données)
12. [Infrastructure Docker](#12-infrastructure-docker)
13. [Tests et CI/CD](#13-tests-et-cicd)
14. [Visualisation](#14-visualisation)
15. [Installation et Démarrage](#15-installation-et-démarrage)
16. [Variables d'Environnement](#16-variables-denvironnement)
17. [Compétences Démontrées](#17-compétences-démontrées)
18. [Décisions d'Architecture](#18-décisions-darchitecture)
19. [Roadmap V2](#19-roadmap-v2)
20. [Auteur et Contact](#20-auteur-et-contact)

---

## 1. Contexte et Problématique

### 1.1 Simulation du cas métier

Ce projet simule l'infrastructure data d'une **plateforme e-commerce de taille intermédiaire** (entre 5 000 et 50 000 commandes par jour). Le problème central : les données sont **éparpillées dans des sources hétérogènes** (base transactionnelle, APIs tierces, fichiers plats, exports marketing), et **aucune vue consolidée** n'existe pour les équipes analytiques.

Les conséquences typiques dans ce contexte :

- Les équipes produit ne peuvent pas suivre les KPIs en temps quasi-réel
- Les données marketing et les données transactionnelles ne sont jamais croisées
- Chaque requête analytique nécessite une jointure manuelle entre plusieurs systèmes
- Aucune traçabilité sur la qualité des données reçues
- Les données brutes sont écrasées par les transformations (perte du raw)

### 1.2 Pourquoi ce projet existe

Ce projet a été conçu pour **répondre à une vraie problématique d'ingénierie** tout en servant de vitrine portfolio. Chaque choix technique — stack, architecture, pattern — est **justifié et documenté** (cf. section [18. Décisions d'Architecture](#18-décisions-darchitecture)).

Il couvre délibérément des sujets variés pour montrer une vision complète du rôle de Data Engineer :

| Sujet | Couverture |
|---|---|
| Ingestion multi-sources | ✅ Python connectors, REST API, SFTP, CSV, SQL |
| Traitement distribué | ✅ PySpark DataFrames + optimisations |
| Modélisation analytique | ✅ dbt, star schema, data lineage |
| Orchestration | ✅ Airflow DAGs, retry, alerting |
| Qualité des données | ✅ Great Expectations, dbt tests |
| Infrastructure as Code | ✅ Docker Compose, Makefile, .env |
| Observabilité | ✅ Logging structuré, métriques de pipeline |
| CI/CD | ✅ GitHub Actions, pre-commit hooks, linting |

---

## 2. Objectifs du Projet

### 2.1 Objectifs techniques

```
✅ Construire un pipeline ELT complet de l'ingestion brute aux marts analytiques
✅ Mettre en place une architecture en couches (Bronze / Silver / Gold)
✅ Orchestrer les traitements via Apache Airflow avec gestion d'erreurs
✅ Utiliser PySpark pour les traitements distribués sur les gros volumes
✅ Modéliser les données avec dbt selon les best practices (staging → marts)
✅ Implémenter des tests de qualité automatisés à chaque étape du pipeline
✅ Conteneuriser toute l'infrastructure avec Docker Compose
✅ Documenter exhaustivement pour une prise en main < 10 minutes
```

### 2.2 Objectifs portfolio

Ce projet démontre aux recruteurs et aux équipes techniques :

- La **capacité à concevoir** une architecture data moderne end-to-end
- La **maîtrise des outils** standards du Data Engineering (Airflow, Spark, dbt)
- La **rigueur professionnelle** : tests, documentation, bonnes pratiques Git
- La **pensée système** : chaque composant est pensé pour interagir avec les autres
- La **capacité à écrire du code maintenable** et lisible par d'autres ingénieurs

---

## 3. Architecture Globale

### 3.1 Vue d'ensemble

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          SOURCES DE DONNÉES                                 │
│                                                                             │
│  [PostgreSQL]   [REST API]   [CSV/SFTP]   [API Ads]   [Webhooks]           │
│   Commandes      Sessions     Produits    Marketing    Événements            │
└────────────┬───────────┬──────────┬────────────┬────────────────────────────┘
             │           │          │            │
             └───────────┴──────────┴────────────┘
                                   │
                    ┌──────────────▼──────────────┐
                    │     ORCHESTRATION (Airflow)  │
                    │   DAGs planifiés + monitoring│
                    └──────────────┬──────────────┘
                                   │
                    ┌──────────────▼──────────────┐
                    │   INGESTION (Python Scripts) │
                    │  Extract + Load → Bronze     │
                    └──────────────┬──────────────┘
                                   │
                    ┌──────────────▼──────────────┐
                    │  VALIDATION (Gr. Expectations│
                    │  Contrôle qualité données brutes│
                    └──────────────┬──────────────┘
                                   │
                    ┌──────────────▼──────────────┐
                    │   PROCESSING (PySpark)       │
                    │  Déduplication, enrichissement│
                    └──────────────┬──────────────┘
                                   │
             ┌─────────────────────▼─────────────────────┐
             │              DATA WAREHOUSE                │
             │              (PostgreSQL)                  │
             │                                           │
             │  ┌──────────┐  ┌──────────┐  ┌────────┐  │
             │  │  BRONZE  │  │  SILVER  │  │  GOLD  │  │
             │  │  (Raw)   │→ │(Staging) │→ │(Marts) │  │
             │  └──────────┘  └──────────┘  └────────┘  │
             └──────────────────────┬────────────────────┘
                                    │
                    ┌───────────────▼───────────────┐
                    │    TRANSFORMATION (dbt)        │
                    │  Models + Tests + Docs + Lineage│
                    └───────────────┬───────────────┘
                                    │
                    ┌───────────────▼───────────────┐
                    │   VISUALISATION (Metabase)     │
                    │  Dashboards + KPIs + Alertes   │
                    └───────────────────────────────┘
```

### 3.2 Pattern ELT vs ETL — Choix justifié

Ce projet utilise le pattern **ELT (Extract → Load → Transform)** plutôt que l'ETL traditionnel.

**Pourquoi ELT ?**

| Critère | ETL | ELT ✅ |
|---|---|---|
| Conservation du raw | ❌ Transformé avant stockage | ✅ Raw stocké tel quel |
| Rejouer les transformations | ❌ Données brutes perdues | ✅ Toujours possible |
| Scalabilité | ❌ Limité par la capacité de transformation | ✅ Délégué au warehouse |
| Time-to-insight | ❌ Long (transformation bloque le load) | ✅ Load rapide, transform asynchrone |
| Compatibilité dbt | ❌ Hors scope | ✅ Natif |

### 3.3 Architecture en couches (Medallion Architecture)

```
BRONZE (raw)
├── Données brutes telles quelles reçues des sources
├── Schéma : raw_{source_name}
├── Aucune transformation, aucun filtrage
├── Versionnage par date d'ingestion (ingested_at)
└── Rétention : 90 jours

SILVER (staging)
├── Nettoyage, typage, déduplication
├── Renommage des colonnes (snake_case, cohérent)
├── Gestion des valeurs nulles et aberrantes
├── Schéma : staging
└── Produit par dbt (modèles stg_*)

GOLD (marts)
├── Tables analytiques agrégées et enrichies
├── Prêtes à consommer par les outils BI
├── Métriques pré-calculées (KPIs métier)
├── Schéma : marts
└── Produit par dbt (modèles mart_*)
```

---

## 4. Stack Technologique

### 4.1 Vue d'ensemble de la stack

```
LANGAGE PRINCIPAL
  Python 3.11
    ├── pandas 2.x          — Manipulation de données (ingestion)
    ├── pyspark 3.5         — Traitement distribué
    ├── apache-airflow 2.8  — Orchestration
    ├── dbt-core 1.7        — Transformation SQL
    ├── dbt-postgres 1.7    — Adapter PostgreSQL pour dbt
    ├── great-expectations  — Qualité des données
    ├── sqlalchemy 2.x      — ORM / connexions SQL
    ├── paramiko            — Connexions SFTP
    ├── requests            — Appels API REST
    └── pytest              — Tests unitaires

INFRASTRUCTURE
  Docker + Docker Compose   — Conteneurisation
  PostgreSQL 15             — Data Warehouse
  Metabase                  — Visualisation BI

QUALITÉ CODE
  black                     — Formatage Python
  flake8                    — Linting Python
  sqlfluff                  — Linting SQL
  pre-commit                — Hooks Git
  GitHub Actions            — CI/CD
```

### 4.2 Justification de chaque choix

| Technologie | Alternatives considérées | Raison du choix |
|---|---|---|
| **Apache Airflow** | Prefect, Dagster, Luigi | Standard de l'industrie, meilleure communauté, riche UI, intégrations natives |
| **Apache Spark** | Dask, Polars, pandas seul | Scalabilité horizontale, standard big data, PySpark = Python natif |
| **dbt** | SQLMesh, custom SQL | Tests intégrés, documentation auto, lineage visuel, adoption massive |
| **PostgreSQL** | BigQuery, Snowflake, DuckDB | Gratuit, local-first, parfait pour portfolio, même SQL qu'en prod cloud |
| **Docker Compose** | Kubernetes, bare metal | Simplicité pour portfolio, reproductibilité garantie en local |
| **Great Expectations** | dbt tests seuls, Soda | Framework dédié data quality, intégration Airflow native |

---

## 5. Sources de Données

### 5.1 Inventaire des sources

| Source | Système | Format | Fréquence | Volume / jour | Méthode d'ingestion |
|---|---|---|---|---|---|
| **Commandes clients** | PostgreSQL transactionnel | SQL rows | Continu (watermark) | ~5 000 lignes | `SQLAlchemy` + incremental |
| **Sessions web** | API fictive (JSON) | REST/JSON | Toutes les heures | ~50 000 événements | `requests` + pagination |
| **Catalogue produits** | Fichier CSV exporté | CSV | Hebdomadaire | ~10 000 lignes | `pandas.read_csv` + upsert |
| **Données marketing** | API Ads simulée | JSON | Quotidien | ~500 lignes | `requests` + auth OAuth2 |
| **Retours produits** | Serveur SFTP | CSV | Quotidien | ~200 lignes | `paramiko` SFTP client |

### 5.2 Schéma des données sources (simplifié)

#### Orders (PostgreSQL source)
```sql
CREATE TABLE orders (
    order_id        UUID PRIMARY KEY,
    customer_id     UUID NOT NULL,
    created_at      TIMESTAMP NOT NULL,
    updated_at      TIMESTAMP NOT NULL,
    status          VARCHAR(20),        -- pending, confirmed, shipped, delivered, cancelled
    total_amount    NUMERIC(10, 2),
    currency        CHAR(3),            -- EUR, USD, GBP
    shipping_country VARCHAR(2),
    discount_code   VARCHAR(50),
    payment_method  VARCHAR(30)
);
```

#### Sessions (API JSON)
```json
{
  "session_id": "sess_abc123",
  "user_id": "usr_xyz789",
  "started_at": "2026-05-03T14:22:00Z",
  "ended_at": "2026-05-03T14:35:42Z",
  "device_type": "mobile",
  "source": "organic",
  "pages_viewed": ["home", "category/electronics", "product/123"],
  "converted": true,
  "order_id": "ord_456"
}
```

#### Products (CSV)
```
product_id,name,category,subcategory,price,stock_quantity,supplier_id,created_at
prod_001,Écouteurs Bluetooth Pro,Electronics,Audio,89.99,234,sup_01,2025-01-15
```

### 5.3 Génération des données fictives

Les données sources sont générées avec des scripts Python utilisant `Faker` et `random`, pour garantir un **volume réaliste** et des **relations cohérentes** entre tables (un order référence un customer_id valide, une session peut référencer un order_id, etc.).

```bash
# Générer les données de seed
make generate-data

# Ou manuellement
python scripts/data_generation/generate_all.py --days 30 --scale medium
```

---

## 6. Structure du Repository

```
dataflow-portfolio/
│
├── 📁 airflow/                        # Orchestration Airflow
│   ├── dags/
│   │   ├── ingestion_orders_dag.py    # DAG ingestion commandes (horaire)
│   │   ├── ingestion_sessions_dag.py  # DAG ingestion sessions (horaire)
│   │   ├── ingestion_products_dag.py  # DAG ingestion produits (hebdo)
│   │   ├── ingestion_marketing_dag.py # DAG ingestion marketing (quotidien)
│   │   ├── spark_processing_dag.py    # DAG traitements Spark (quotidien)
│   │   ├── dbt_transform_dag.py       # DAG transformations dbt (quotidien)
│   │   └── data_quality_dag.py        # DAG Great Expectations (quotidien)
│   ├── plugins/
│   │   ├── operators/
│   │   │   ├── spark_submit_operator.py
│   │   │   └── dbt_operator.py
│   │   └── hooks/
│   │       └── sftp_hook.py
│   └── config/
│       └── airflow.cfg
│
├── 📁 ingestion/                      # Scripts d'extraction et chargement
│   ├── connectors/
│   │   ├── base_connector.py          # Classe abstraite + retry logic
│   │   ├── postgres_connector.py      # Connexion PostgreSQL source
│   │   ├── rest_api_connector.py      # Connexion REST API générique
│   │   ├── sftp_connector.py          # Connexion SFTP
│   │   └── csv_connector.py           # Lecture CSV local/remote
│   ├── loaders/
│   │   ├── base_loader.py             # Classe abstraite loader
│   │   ├── bronze_loader.py           # Chargement couche Bronze
│   │   └── upsert_loader.py           # Upsert avec gestion des doublons
│   ├── pipelines/
│   │   ├── orders_pipeline.py         # Pipeline complet commandes
│   │   ├── sessions_pipeline.py       # Pipeline complet sessions
│   │   ├── products_pipeline.py       # Pipeline complet produits
│   │   ├── marketing_pipeline.py      # Pipeline complet marketing
│   │   └── returns_pipeline.py        # Pipeline complet retours
│   └── utils/
│       ├── logger.py                  # Logger JSON structuré
│       ├── watermark.py               # Gestion des watermarks incrémentaux
│       └── schema_validator.py        # Validation de schéma à l'ingestion
│
├── 📁 spark/                          # Jobs PySpark
│   ├── jobs/
│   │   ├── deduplicate_orders.py      # Déduplication des commandes
│   │   ├── enrich_sessions.py         # Enrichissement sessions + jointure orders
│   │   ├── compute_customer_stats.py  # Statistiques clients agrégées
│   │   └── aggregate_daily_revenue.py # Agrégation revenue journalière
│   ├── utils/
│   │   ├── spark_session.py           # Factory SparkSession configurée
│   │   ├── data_quality.py            # Fonctions qualité Spark
│   │   └── schema_definitions.py      # Schémas StructType explicites
│   └── tests/
│       ├── test_deduplicate_orders.py
│       └── test_enrich_sessions.py
│
├── 📁 dbt/                            # Projet dbt
│   ├── models/
│   │   ├── staging/                   # SILVER — nettoyage et typage
│   │   │   ├── _staging__sources.yml  # Déclaration des sources Bronze
│   │   │   ├── _staging__models.yml   # Documentation + tests des modèles
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_sessions.sql
│   │   │   ├── stg_products.sql
│   │   │   ├── stg_marketing.sql
│   │   │   └── stg_returns.sql
│   │   ├── intermediate/              # Modèles de calcul intermédiaires
│   │   │   ├── int_orders_enriched.sql
│   │   │   ├── int_sessions_with_orders.sql
│   │   │   └── int_customer_lifetime_value.sql
│   │   └── marts/                     # GOLD — tables analytiques
│   │       ├── _marts__models.yml
│   │       ├── mart_orders_daily.sql
│   │       ├── mart_revenue_by_product.sql
│   │       ├── mart_customer_lifetime_value.sql
│   │       ├── mart_funnel_conversion.sql
│   │       └── mart_returns_analysis.sql
│   ├── tests/
│   │   ├── assert_revenue_positive.sql
│   │   └── assert_no_future_orders.sql
│   ├── macros/
│   │   ├── generate_schema_name.sql
│   │   └── safe_divide.sql
│   ├── seeds/
│   │   └── dim_countries.csv          # Table de référence pays
│   ├── snapshots/
│   │   └── products_snapshot.sql      # SCD Type 2 sur le catalogue
│   ├── dbt_project.yml
│   └── profiles.yml.example
│
├── 📁 quality/                        # Great Expectations
│   ├── expectations/
│   │   ├── bronze_orders.json
│   │   ├── bronze_sessions.json
│   │   └── gold_mart_orders_daily.json
│   ├── checkpoints/
│   │   └── daily_quality_checkpoint.yml
│   └── great_expectations.yml
│
├── 📁 infrastructure/                 # Docker et configuration
│   ├── docker-compose.yml             # Stack complète locale
│   ├── docker-compose.dev.yml         # Override pour le développement
│   ├── Dockerfile.airflow             # Image Airflow custom
│   ├── Dockerfile.spark               # Image Spark custom
│   └── postgres/
│       ├── init.sql                   # Initialisation schemas PostgreSQL
│       └── pg_hba.conf
│
├── 📁 scripts/                        # Scripts utilitaires
│   ├── data_generation/
│   │   ├── generate_all.py
│   │   ├── generate_orders.py
│   │   ├── generate_sessions.py
│   │   └── generate_products.py
│   ├── setup/
│   │   ├── init_airflow.sh            # Initialisation Airflow (users, connections)
│   │   └── init_postgres.sh           # Création des schémas et rôles
│   └── monitoring/
│       └── check_pipeline_health.py   # Script de santé du pipeline
│
├── 📁 tests/                          # Tests globaux
│   ├── unit/
│   │   ├── test_connectors.py
│   │   ├── test_loaders.py
│   │   └── test_watermark.py
│   └── integration/
│       ├── test_ingestion_pipeline.py
│       └── test_dbt_models.py
│
├── 📁 docs/                           # Documentation
│   ├── architecture.md                # Ce fichier
│   ├── data_dictionary.md             # Dictionnaire des données
│   ├── runbook.md                     # Procédures opérationnelles
│   └── diagrams/
│       ├── architecture.png
│       └── dbt_lineage.png
│
├── 📁 .github/
│   └── workflows/
│       ├── ci.yml                     # Tests + linting sur PR
│       └── dbt_slim_ci.yml            # dbt CI avec state comparison
│
├── .env.example                       # Template variables d'environnement
├── .pre-commit-config.yaml            # Hooks pre-commit
├── Makefile                           # Commandes courantes
├── pyproject.toml                     # Config Python (black, flake8, pytest)
├── requirements.txt                   # Dépendances Python
├── requirements-dev.txt               # Dépendances dev (tests, linting)
└── README.md                          # Ce fichier
```

---

## 7. Pipeline ELT — Détail des Étapes

### 7.1 Extraction (Extract)

Chaque source a son propre connecteur héritant d'une classe abstraite `BaseConnector` :

```python
# ingestion/connectors/base_connector.py

from abc import ABC, abstractmethod
from typing import Iterator
import logging
import time

class BaseConnector(ABC):
    """
    Classe abstraite définissant l'interface de tous les connecteurs d'ingestion.
    Implémente le retry automatique avec backoff exponentiel.
    """

    def __init__(self, source_name: str, max_retries: int = 3, backoff_factor: float = 2.0):
        self.source_name = source_name
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.logger = logging.getLogger(f"connector.{source_name}")

    @abstractmethod
    def extract(self, **kwargs) -> Iterator[dict]:
        """Extrait les données de la source. Retourne un générateur de dicts."""
        pass

    def extract_with_retry(self, **kwargs) -> Iterator[dict]:
        """Wraps extract() avec retry automatique et backoff exponentiel."""
        for attempt in range(self.max_retries):
            try:
                yield from self.extract(**kwargs)
                return
            except Exception as e:
                wait = self.backoff_factor ** attempt
                self.logger.warning(
                    f"Attempt {attempt + 1}/{self.max_retries} failed: {e}. "
                    f"Retrying in {wait}s..."
                )
                if attempt == self.max_retries - 1:
                    raise
                time.sleep(wait)
```

#### Ingestion incrémentale avec watermarks

```python
# ingestion/utils/watermark.py

class WatermarkManager:
    """
    Gère les watermarks pour l'ingestion incrémentale.
    Stocke le dernier timestamp traité par source dans une table de métadonnées.
    """

    def get_last_watermark(self, source: str) -> datetime:
        query = """
            SELECT last_processed_at
            FROM metadata.ingestion_watermarks
            WHERE source_name = :source
        """
        # ...

    def update_watermark(self, source: str, new_watermark: datetime) -> None:
        upsert_query = """
            INSERT INTO metadata.ingestion_watermarks (source_name, last_processed_at)
            VALUES (:source, :watermark)
            ON CONFLICT (source_name) DO UPDATE
            SET last_processed_at = EXCLUDED.last_processed_at
        """
        # ...
```

### 7.2 Chargement Bronze (Load)

```python
# ingestion/loaders/bronze_loader.py

class BronzeLoader:
    """
    Charge les données brutes dans la couche Bronze.
    Ajoute les métadonnées d'ingestion (timestamp, source, run_id).
    Ne transforme JAMAIS les données — le raw est sacré.
    """

    def load(self, records: Iterator[dict], target_table: str, run_id: str) -> int:
        """
        Charge les records en ajoutant les colonnes de traçabilité :
        - _ingested_at : timestamp UTC d'ingestion
        - _source_name : nom du système source
        - _run_id      : identifiant unique du run Airflow
        - _row_hash    : hash MD5 de la ligne pour déduplication aval
        """
        enriched = (
            {
                **record,
                "_ingested_at": datetime.utcnow().isoformat(),
                "_source_name": self.source_name,
                "_run_id": run_id,
                "_row_hash": self._compute_hash(record),
            }
            for record in records
        )
        # Bulk insert par batches de 1000
        return self._bulk_insert(enriched, target_table, batch_size=1000)
```

---

## 8. Modélisation dbt

### 8.1 Conventions de nommage

| Couche | Préfixe | Exemple | Description |
|---|---|---|---|
| Sources Bronze | `raw_` | `raw_orders` | Déclaré dans `_staging__sources.yml` |
| Staging (Silver) | `stg_` | `stg_orders` | Nettoyage + typage |
| Intermédiaire | `int_` | `int_orders_enriched` | Calculs intermédiaires |
| Marts (Gold) | `mart_` | `mart_orders_daily` | Tables analytiques finales |
| Snapshots | `snap_` | `snap_products` | SCD Type 2 |
| Seeds | aucun | `dim_countries` | Données de référence statiques |

### 8.2 Exemple de modèle staging

```sql
-- dbt/models/staging/stg_orders.sql
-- Objectif : nettoyer et normaliser les données brutes de commandes

with source as (
    select * from {{ source('bronze', 'raw_orders') }}
),

cleaned as (
    select
        -- Identifiants
        order_id::uuid                              as order_id,
        customer_id::uuid                           as customer_id,

        -- Dates — forcer le timezone UTC
        created_at at time zone 'UTC'               as created_at,
        updated_at at time zone 'UTC'               as updated_at,

        -- Statut — normaliser en lowercase
        lower(trim(status))                         as status,

        -- Montants — gestion des nulls et négatifs aberrants
        case
            when total_amount < 0 then null
            else total_amount::numeric(10, 2)
        end                                         as total_amount,

        -- Devise — normaliser en uppercase
        upper(trim(currency))                       as currency,

        -- Pays — standardiser sur 2 lettres ISO
        upper(left(trim(shipping_country), 2))      as shipping_country,

        -- Champs optionnels
        nullif(trim(discount_code), '')             as discount_code,
        lower(trim(payment_method))                 as payment_method,

        -- Métadonnées d'ingestion (pour la traçabilité)
        _ingested_at,
        _run_id

    from source
    where
        -- Éliminer les lignes sans identifiant clé
        order_id is not null
        and customer_id is not null
        and created_at is not null
),

-- Déduplication : garder la version la plus récente d'un order
deduped as (
    select *,
        row_number() over (
            partition by order_id
            order by updated_at desc, _ingested_at desc
        ) as row_num
    from cleaned
)

select * from deduped where row_num = 1
```

### 8.3 Exemple de modèle mart (Gold)

```sql
-- dbt/models/marts/mart_orders_daily.sql
-- KPIs quotidiens des commandes

with orders as (
    select * from {{ ref('stg_orders') }}
),

daily_metrics as (
    select
        date_trunc('day', created_at)::date             as order_date,
        shipping_country,
        payment_method,
        status,

        -- Volume
        count(*)                                         as total_orders,
        count(distinct customer_id)                      as unique_customers,

        -- Revenus
        sum(case when status = 'delivered' then total_amount else 0 end)
                                                         as confirmed_revenue,
        sum(total_amount)                                as gross_revenue,
        avg(total_amount)                                as avg_order_value,

        -- Taux
        {{ safe_divide('sum(case when status = \'cancelled\' then 1 else 0 end)',
                       'count(*)') }}                    as cancellation_rate,

        -- Promotions
        count(case when discount_code is not null then 1 end)
                                                         as orders_with_discount,
        {{ safe_divide('count(case when discount_code is not null then 1 end)',
                       'count(*)') }}                    as discount_rate

    from orders
    group by 1, 2, 3, 4
)

select * from daily_metrics
```

### 8.4 Tests dbt

```yaml
# dbt/models/staging/_staging__models.yml

version: 2

models:
  - name: stg_orders
    description: "Commandes nettoyées et normalisées depuis la source PostgreSQL"
    columns:
      - name: order_id
        description: "Identifiant unique de la commande (UUID)"
        tests:
          - not_null
          - unique

      - name: customer_id
        description: "Référence vers le client"
        tests:
          - not_null

      - name: status
        description: "Statut actuel de la commande"
        tests:
          - not_null
          - accepted_values:
              values: ['pending', 'confirmed', 'shipped', 'delivered', 'cancelled']

      - name: total_amount
        description: "Montant total de la commande en devise locale"
        tests:
          - not_null
          - dbt_utils.expression_is_true:
              expression: ">= 0"

      - name: currency
        tests:
          - not_null
          - accepted_values:
              values: ['EUR', 'USD', 'GBP', 'CHF']

      - name: created_at
        tests:
          - not_null
```

### 8.5 Snapshot SCD Type 2 — Catalogue Produits

```sql
-- dbt/snapshots/products_snapshot.sql
-- Capture l'historique des changements de prix et de stock

{% snapshot snap_products %}

{{
    config(
        target_schema='snapshots',
        unique_key='product_id',
        strategy='check',
        check_cols=['price', 'stock_quantity', 'name'],
    )
}}

select * from {{ source('bronze', 'raw_products') }}

{% endsnapshot %}
```

---

## 9. Orchestration Airflow

### 9.1 Vue des DAGs

| DAG | Schedule | Dépend de | Durée estimée | Criticité |
|---|---|---|---|---|
| `ingestion_orders` | `0 * * * *` (horaire) | — | ~3 min | 🔴 Haute |
| `ingestion_sessions` | `0 * * * *` (horaire) | — | ~5 min | 🔴 Haute |
| `ingestion_products` | `0 6 * * 1` (lundi 6h) | — | ~2 min | 🟡 Moyenne |
| `ingestion_marketing` | `0 3 * * *` (3h quotidien) | — | ~4 min | 🟡 Moyenne |
| `ingestion_returns` | `0 8 * * *` (8h quotidien) | — | ~2 min | 🟡 Moyenne |
| `spark_processing` | `0 5 * * *` (5h quotidien) | Toutes ingestions J-1 | ~15 min | 🔴 Haute |
| `dbt_transform` | `0 6 * * *` (6h quotidien) | `spark_processing` | ~10 min | 🔴 Haute |
| `data_quality` | `0 7 * * *` (7h quotidien) | `dbt_transform` | ~5 min | 🔴 Haute |

### 9.2 Exemple de DAG

```python
# airflow/dags/dbt_transform_dag.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable
from datetime import timedelta

from plugins.operators.dbt_operator import DbtRunOperator, DbtTestOperator

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": [Variable.get("alert_email", default_var="alerts@company.com")],
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="dbt_transform_daily",
    description="Transformations dbt : staging → intermediate → marts",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    default_args=default_args,
    catchup=False,
    tags=["dbt", "transform", "daily"],
    doc_md="""
    ## DAG dbt Transform Daily

    Ce DAG exécute les transformations dbt dans l'ordre :
    1. `dbt run --select staging` — Couche Silver (nettoyage)
    2. `dbt test --select staging` — Validation Silver
    3. `dbt run --select intermediate` — Calculs intermédiaires
    4. `dbt run --select marts` — Couche Gold (analytique)
    5. `dbt test --select marts` — Validation Gold
    6. `dbt docs generate` — Mise à jour documentation
    """,
) as dag:

    run_staging = DbtRunOperator(
        task_id="dbt_run_staging",
        select="staging",
    )

    test_staging = DbtTestOperator(
        task_id="dbt_test_staging",
        select="staging",
    )

    run_intermediate = DbtRunOperator(
        task_id="dbt_run_intermediate",
        select="intermediate",
    )

    run_marts = DbtRunOperator(
        task_id="dbt_run_marts",
        select="marts",
    )

    test_marts = DbtTestOperator(
        task_id="dbt_test_marts",
        select="marts",
    )

    # Dépendances
    run_staging >> test_staging >> run_intermediate >> run_marts >> test_marts
```

---

## 10. Traitement Spark

### 10.1 Cas d'usage Spark dans ce projet

Spark est utilisé pour des traitements que PostgreSQL ou dbt seuls ne géreraient pas efficacement à grande échelle :

| Job Spark | Pourquoi Spark et pas SQL ? |
|---|---|
| `deduplicate_orders` | Déduplication complexe sur fenêtres temporelles glissantes |
| `enrich_sessions` | Jointure massive sessions × catalogue (50K × 10K lignes) |
| `compute_customer_stats` | Agrégations de séries temporelles par client |
| `aggregate_daily_revenue` | Calculs avec window functions sur tout l'historique |

### 10.2 Exemple de job PySpark

```python
# spark/jobs/enrich_sessions.py

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType

from utils.spark_session import get_spark_session
from utils.schema_definitions import SESSION_SCHEMA, ORDER_SCHEMA

def enrich_sessions(spark: SparkSession, execution_date: str) -> None:
    """
    Enrichit les sessions web avec les données de commandes correspondantes.

    Logique :
    - Jointure LEFT entre sessions et orders sur order_id
    - Calcul de la durée de session en secondes
    - Attribution du canal d'acquisition enrichi
    - Calcul du nombre de pages vues par catégorie
    """

    # Lecture depuis la couche Bronze
    sessions = spark.read \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/datawarehouse") \
        .option("dbtable", "raw.raw_sessions") \
        .option("user", "${DB_USER}") \
        .option("password", "${DB_PASSWORD}") \
        .load() \
        .filter(F.col("_ingested_at").cast("date") == execution_date)

    orders = spark.read \
        .format("jdbc") \
        .option("dbtable", "raw.raw_orders") \
        .load()

    # Enrichissement
    enriched = sessions \
        .join(
            orders.select("order_id", "total_amount", "status"),
            on="order_id",
            how="left"
        ) \
        .withColumn(
            "session_duration_seconds",
            F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")
        ) \
        .withColumn(
            "is_bounced",
            F.size(F.col("pages_viewed")) <= 1
        ) \
        .withColumn(
            "acquisition_channel",
            F.when(F.col("source") == "organic", "SEO")
             .when(F.col("source") == "paid", "SEM")
             .when(F.col("source").startswith("email"), "Email")
             .otherwise("Direct")
        ) \
        .withColumn(
            "page_count",
            F.size(F.col("pages_viewed"))
        )

    # Écriture dans Silver
    enriched.write \
        .format("jdbc") \
        .option("dbtable", "staging.sessions_enriched") \
        .mode("append") \
        .save()

    # Log des métriques
    total = enriched.count()
    converted = enriched.filter(F.col("converted") == True).count()
    print(f"Sessions enrichies : {total} | Converties : {converted} ({converted/total:.1%})")
```

### 10.3 Configuration SparkSession

```python
# spark/utils/spark_session.py

def get_spark_session(app_name: str, local: bool = True) -> SparkSession:
    """
    Factory pour créer une SparkSession configurée.
    En mode portfolio (local), optimisée pour une machine dev standard.
    """
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.jars", "/opt/spark/jars/postgresql-42.6.0.jar")

    if local:
        builder = builder \
            .master("local[*]") \
            .config("spark.driver.memory", "4g") \
            .config("spark.executor.memory", "2g") \
            .config("spark.sql.shuffle.partitions", "8")

    return builder.getOrCreate()
```

---

## 11. Qualité des Données

### 11.1 Stratégie multi-niveaux

La qualité des données est validée à **trois niveaux distincts** du pipeline :

```
NIVEAU 1 — Ingestion (Python)
  → Validation de schéma à l'ingestion (types, champs obligatoires)
  → Rejets en quarantaine avec log détaillé

NIVEAU 2 — Bronze (Great Expectations)
  → Validations statistiques : nullity %, distributions, ranges
  → Détection d'anomalies volumétriques (chute/spike soudain)
  → Rapport HTML auto-généré après chaque run

NIVEAU 3 — dbt (tests déclaratifs)
  → Tests de contraintes : not_null, unique, accepted_values
  → Tests de relations : foreign keys entre tables
  → Tests personnalisés : logique métier
```

### 11.2 Expectations Great Expectations (exemple)

```json
// quality/expectations/bronze_orders.json
{
  "expectation_suite_name": "bronze_orders",
  "expectations": [
    {
      "expectation_type": "expect_column_values_to_not_be_null",
      "kwargs": { "column": "order_id", "mostly": 1.0 }
    },
    {
      "expectation_type": "expect_column_values_to_be_unique",
      "kwargs": { "column": "order_id" }
    },
    {
      "expectation_type": "expect_column_values_to_be_in_set",
      "kwargs": {
        "column": "status",
        "value_set": ["pending", "confirmed", "shipped", "delivered", "cancelled"]
      }
    },
    {
      "expectation_type": "expect_column_values_to_be_between",
      "kwargs": {
        "column": "total_amount",
        "min_value": 0,
        "max_value": 10000,
        "mostly": 0.99
      }
    },
    {
      "expectation_type": "expect_table_row_count_to_be_between",
      "kwargs": {
        "min_value": 1000,
        "max_value": 20000
      }
    }
  ]
}
```

### 11.3 Gestion des rejets

```python
# ingestion/loaders/bronze_loader.py

def load_with_quarantine(self, records, target_table, run_id):
    """
    Charge les données valides en Bronze.
    Les lignes invalides sont envoyées en quarantaine avec le motif de rejet.
    """
    valid, rejected = [], []

    for record in records:
        errors = self.schema_validator.validate(record)
        if errors:
            rejected.append({
                **record,
                "_rejection_reason": str(errors),
                "_rejected_at": datetime.utcnow().isoformat(),
                "_run_id": run_id,
            })
        else:
            valid.append(record)

    if rejected:
        self.logger.warning(
            f"Quarantine: {len(rejected)} records rejected "
            f"({len(rejected) / (len(valid) + len(rejected)):.1%})"
        )
        self._bulk_insert(rejected, f"quarantine.{target_table}", batch_size=1000)

    return self._bulk_insert(valid, target_table, batch_size=1000)
```

---

## 12. Infrastructure Docker

### 12.1 Services Docker Compose

```yaml
# infrastructure/docker-compose.yml

version: "3.9"

services:

  # ─── Data Warehouse ───────────────────────────────────────
  postgres:
    image: postgres:15-alpine
    environment:
      POSTGRES_DB: ${POSTGRES_DB:-datawarehouse}
      POSTGRES_USER: ${POSTGRES_USER:-dataflow}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./postgres/init.sql:/docker-entrypoint-initdb.d/init.sql
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER}"]
      interval: 10s
      retries: 5

  # ─── Orchestration ────────────────────────────────────────
  airflow-webserver:
    build:
      context: .
      dockerfile: Dockerfile.airflow
    depends_on:
      postgres:
        condition: service_healthy
    environment:
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres/${POSTGRES_DB}
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__WEBSERVER__SECRET_KEY: ${AIRFLOW_SECRET_KEY}
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/plugins:/opt/airflow/plugins
      - airflow_logs:/opt/airflow/logs
    ports:
      - "8080:8080"
    command: webserver

  airflow-scheduler:
    build:
      context: .
      dockerfile: Dockerfile.airflow
    depends_on:
      - airflow-webserver
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/plugins:/opt/airflow/plugins
      - airflow_logs:/opt/airflow/logs
    command: scheduler

  # ─── Traitement Spark ─────────────────────────────────────
  spark-master:
    build:
      context: .
      dockerfile: Dockerfile.spark
    environment:
      SPARK_MODE: master
    ports:
      - "8090:8080"   # Spark UI
      - "7077:7077"   # Spark master port

  spark-worker:
    build:
      context: .
      dockerfile: Dockerfile.spark
    environment:
      SPARK_MODE: worker
      SPARK_MASTER_URL: spark://spark-master:7077
      SPARK_WORKER_MEMORY: 2g
      SPARK_WORKER_CORES: 2
    depends_on:
      - spark-master

  # ─── Visualisation ────────────────────────────────────────
  metabase:
    image: metabase/metabase:v0.47
    depends_on:
      - postgres
    ports:
      - "3000:3000"
    environment:
      MB_DB_TYPE: postgres
      MB_DB_HOST: postgres
      MB_DB_USER: ${POSTGRES_USER}
      MB_DB_PASS: ${POSTGRES_PASSWORD}
      MB_DB_DBNAME: ${POSTGRES_DB}

volumes:
  postgres_data:
  airflow_logs:
```

### 12.2 Schémas PostgreSQL initialisés

```sql
-- infrastructure/postgres/init.sql

-- Couche Bronze — données brutes
CREATE SCHEMA IF NOT EXISTS raw;

-- Couche Silver — données staging dbt
CREATE SCHEMA IF NOT EXISTS staging;

-- Couche intermédiaire dbt
CREATE SCHEMA IF NOT EXISTS intermediate;

-- Couche Gold — marts analytiques
CREATE SCHEMA IF NOT EXISTS marts;

-- Snapshots SCD2
CREATE SCHEMA IF NOT EXISTS snapshots;

-- Métadonnées pipeline
CREATE SCHEMA IF NOT EXISTS metadata;

-- Quarantaine — lignes rejetées
CREATE SCHEMA IF NOT EXISTS quarantine;

-- Table de watermarks
CREATE TABLE IF NOT EXISTS metadata.ingestion_watermarks (
    source_name         VARCHAR(100) PRIMARY KEY,
    last_processed_at   TIMESTAMP NOT NULL,
    updated_at          TIMESTAMP DEFAULT NOW()
);

-- Table de métriques de run
CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dag_id          VARCHAR(200),
    source_name     VARCHAR(100),
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    status          VARCHAR(20),     -- success, failed, partial
    rows_extracted  INTEGER,
    rows_loaded     INTEGER,
    rows_rejected   INTEGER,
    error_message   TEXT
);
```

---

## 13. Tests et CI/CD

### 13.1 Stratégie de tests

```
Tests Unitaires (pytest)
  ├── connectors/     — Mock des sources, test de la logique d'extraction
  ├── loaders/        — Test du chargement, des rejets, des watermarks
  └── spark/          — Test des transformations Spark (SparkSession locale)

Tests d'Intégration
  ├── test_ingestion_pipeline.py  — Pipeline complet sur Docker test
  └── test_dbt_models.py          — dbt build sur données de seed

Tests dbt
  ├── Tests génériques  — not_null, unique, accepted_values, relationships
  ├── Tests custom SQL  — logique métier (ex: revenu toujours positif)
  └── dbt Slim CI       — ne teste que les modèles modifiés (via state)
```

### 13.2 Makefile

```makefile
# Makefile — commandes courantes du projet

.PHONY: help up down build test lint docs generate-data

help:
	@echo "DataFlow — Commandes disponibles :"
	@echo "  make up            — Démarrer toute la stack Docker"
	@echo "  make down          — Arrêter la stack"
	@echo "  make build         — Rebuild les images Docker"
	@echo "  make test          — Lancer tous les tests"
	@echo "  make lint          — Linting Python + SQL"
	@echo "  make docs          — Générer la documentation dbt"
	@echo "  make generate-data — Générer les données de seed fictives"
	@echo "  make dbt-run       — Exécuter tous les modèles dbt"
	@echo "  make dbt-test      — Tester tous les modèles dbt"
	@echo "  make quality       — Lancer Great Expectations"

up:
	docker-compose -f infrastructure/docker-compose.yml up -d
	@echo "✅ Stack démarrée. Airflow : http://localhost:8080 | Metabase : http://localhost:3000"

down:
	docker-compose -f infrastructure/docker-compose.yml down

build:
	docker-compose -f infrastructure/docker-compose.yml build

test:
	pytest tests/ -v --tb=short --cov=ingestion --cov=spark --cov-report=term-missing

lint:
	black --check ingestion/ spark/ airflow/
	flake8 ingestion/ spark/ airflow/
	cd dbt && sqlfluff lint models/

docs:
	cd dbt && dbt docs generate && dbt docs serve --port 8085

generate-data:
	python scripts/data_generation/generate_all.py --days 30 --scale medium

dbt-run:
	cd dbt && dbt run

dbt-test:
	cd dbt && dbt test

quality:
	python -m great_expectations checkpoint run daily_quality_checkpoint
```

### 13.3 GitHub Actions CI

```yaml
# .github/workflows/ci.yml

name: CI Pipeline

on:
  pull_request:
    branches: [main, develop]

jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install black flake8 sqlfluff
      - run: black --check ingestion/ spark/ airflow/
      - run: flake8 ingestion/ spark/ airflow/
      - run: cd dbt && sqlfluff lint models/

  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:15
        env:
          POSTGRES_PASSWORD: testpass
          POSTGRES_DB: test_dw
        options: >-
          --health-cmd pg_isready
          --health-interval 10s
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install -r requirements-dev.txt
      - run: pytest tests/unit/ -v --tb=short
      - run: pytest tests/integration/ -v --tb=short
        env:
          TEST_DB_URL: postgresql://postgres:testpass@localhost/test_dw

  dbt-slim-ci:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0
      - run: pip install dbt-postgres
      - run: |
          cd dbt
          dbt deps
          # Slim CI : ne tourne que les modèles modifiés depuis main
          dbt build --select state:modified+ --defer --state ./prod-artifacts
        env:
          DBT_PROFILES_DIR: ./dbt
```

---

## 14. Visualisation

### 14.1 Dashboards Metabase

Quatre dashboards sont configurés dans Metabase, connecté directement aux tables Gold :

**Dashboard 1 — Revenue Overview**
- Revenu total quotidien / mensuel (avec comparaison M-1)
- Revenu par pays (carte choroplèthe)
- Top 10 produits par CA
- Panier moyen dans le temps

**Dashboard 2 — Orders & Operations**
- Volume de commandes par heure (heatmap)
- Taux d'annulation et motifs
- Délai moyen de livraison par pays
- Utilisation des codes promo

**Dashboard 3 — Customer Analytics**
- Répartition par LTV (Lifetime Value)
- Cohortes de rétention (heatmap mensuelle)
- Part des nouveaux vs récurrents
- Score de satisfaction (NPS simulé)

**Dashboard 4 — Pipeline Monitoring**
- Statut des derniers runs Airflow
- Volume ingéré par source (J-7)
- Taux de rejet par source
- Latence des données (freshness)

### 14.2 Monitoring du pipeline (table Gold dédiée)

```sql
-- mart dédié au monitoring du pipeline lui-même

select
    dag_id,
    source_name,
    date_trunc('day', started_at)::date as run_date,
    count(*) as total_runs,
    sum(case when status = 'success' then 1 else 0 end) as successful_runs,
    avg(extract(epoch from (finished_at - started_at))) as avg_duration_seconds,
    sum(rows_loaded) as total_rows_loaded,
    sum(rows_rejected) as total_rows_rejected,
    round(sum(rows_rejected)::numeric / nullif(sum(rows_loaded), 0) * 100, 2) as rejection_rate_pct
from metadata.pipeline_runs
where started_at >= current_date - interval '7 days'
group by 1, 2, 3
order by 3 desc, 1
```

---

## 15. Installation et Démarrage

### 15.1 Prérequis

```
Docker Desktop >= 4.x    (Mac/Windows) ou Docker Engine + Compose (Linux)
Python 3.11+             (pour les scripts locaux uniquement)
Git
Make                     (optionnel, pour les commandes Makefile)
RAM minimum : 8 Go       (recommandé : 16 Go pour Spark)
```

### 15.2 Installation en 5 étapes

```bash
# 1. Cloner le repository
git clone https://github.com/votre-username/dataflow-portfolio.git
cd dataflow-portfolio

# 2. Configurer les variables d'environnement
cp .env.example .env
# Éditer .env avec vos paramètres (les defaults fonctionnent pour la démo)

# 3. Démarrer toute la stack Docker
make up
# ou : docker-compose -f infrastructure/docker-compose.yml up -d

# 4. Générer les données fictives
make generate-data

# 5. Lancer le pipeline manuellement pour la première fois
make dbt-run
```

### 15.3 URLs des interfaces

| Service | URL | Credentials par défaut |
|---|---|---|
| Airflow UI | http://localhost:8080 | admin / admin |
| Metabase | http://localhost:3000 | Setup au premier lancement |
| Spark UI | http://localhost:8090 | — |
| dbt Docs | http://localhost:8085 | `make docs` à lancer |

### 15.4 Vérifier que tout fonctionne

```bash
# Vérifier l'état des containers
docker-compose ps

# Lancer les tests
make test

# Vérifier la qualité des données
make quality

# Voir les logs du pipeline
docker-compose logs -f airflow-scheduler
```

---

## 16. Variables d'Environnement

```bash
# .env.example — copier en .env et adapter

# ─── PostgreSQL ───────────────────────────────────────────
POSTGRES_DB=datawarehouse
POSTGRES_USER=dataflow
POSTGRES_PASSWORD=changeme_in_prod

# ─── Airflow ──────────────────────────────────────────────
AIRFLOW_SECRET_KEY=your-secret-key-min-32-chars
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin
ALERT_EMAIL=your.email@example.com

# ─── Sources fictives ─────────────────────────────────────
ORDERS_API_URL=http://mock-api:8000/orders
SESSIONS_API_URL=http://mock-api:8000/sessions
MARKETING_API_KEY=fake-api-key-for-demo
SFTP_HOST=mock-sftp
SFTP_USER=dataflow
SFTP_PASSWORD=sftp_pass

# ─── Spark ────────────────────────────────────────────────
SPARK_MASTER_URL=spark://spark-master:7077
SPARK_DRIVER_MEMORY=4g
SPARK_EXECUTOR_MEMORY=2g

# ─── dbt ──────────────────────────────────────────────────
DBT_PROFILES_DIR=./dbt
DBT_TARGET=dev

# ─── Data génération ──────────────────────────────────────
DATA_SEED_SCALE=medium       # small | medium | large
DATA_SEED_DAYS=30
DATA_SEED_RANDOM_SEED=42
```

---

## 17. Compétences Démontrées

### 17.1 Résumé technique

Ce projet couvre **l'intégralité du spectre Data Engineering** :

| Domaine | Technologie | Niveau de couverture |
|---|---|---|
| **Ingestion** | Python, requests, paramiko, SQLAlchemy | Connecteurs multi-sources, retry, watermarks, quarantaine |
| **Traitement distribué** | Apache Spark (PySpark) | DataFrames, joins, window functions, optimisations |
| **Transformation** | dbt Core + dbt-postgres | Staging, intermediate, marts, snapshots, macros, tests |
| **Orchestration** | Apache Airflow 2.x | DAGs, dépendances, retry, alerting, custom operators |
| **Qualité données** | Great Expectations + dbt tests | Validations statistiques, contraintes, quarantaine |
| **Infrastructure** | Docker, Docker Compose | Stack complète reproductible, multi-services |
| **Base de données** | PostgreSQL 15 | Schémas, rôles, upsert, partitionnement logique |
| **Modélisation** | Star schema, SCD Type 2 | Dimensions, faits, historisation |
| **Bonnes pratiques** | Git, pre-commit, black, flake8, sqlfluff | CI/CD, linting, tests auto |
| **Documentation** | Markdown, dbt docs | README exhaustif, dictionnaire des données, runbook |
| **Observabilité** | Logging JSON, métadonnées pipeline | Traçabilité, métriques de run, monitoring |
| **Visualisation** | Metabase | Dashboards BI connectés aux tables Gold |

### 17.2 Ce projet démontre la capacité à...

- ✅ Concevoir une **architecture data scalable** de A à Z
- ✅ Écrire du code Python **maintenable, testé et documenté**
- ✅ Modéliser des données avec **dbt selon les best practices** de l'industrie
- ✅ Orchestrer des workflows complexes avec **Airflow** en production
- ✅ Utiliser **Spark** pour des traitements distribués réels
- ✅ Mettre en place une **stratégie de qualité des données** multi-niveaux
- ✅ Travailler avec **Docker** pour une infrastructure reproductible
- ✅ Appliquer les **bonnes pratiques Git** (branches, PR, CI/CD)
- ✅ **Documenter** un projet pour qu'il soit compréhensible par n'importe quel ingénieur

---

## 18. Décisions d'Architecture

### 18.1 Pourquoi PostgreSQL plutôt que BigQuery/Snowflake ?

En environnement portfolio local, PostgreSQL offre :
- Zéro coût (pas de cloud billing)
- SQL identique à ce qu'on écrit en production cloud
- Compatibilité native avec dbt, Airflow, Metabase
- Facilité de reproduction locale pour les reviewers

En V2, le projet sera migré sur **BigQuery** (GCP Free Tier) pour démontrer l'utilisation d'un vrai Data Warehouse cloud.

### 18.2 Pourquoi ELT et pas ETL ?

Le pattern ELT est aujourd'hui le standard dans les équipes data modernes car il préserve le raw, permet de rejouer les transformations, et délègue la puissance de calcul au warehouse. La majorité des entreprises utilisant dbt adoptent ELT par construction.

### 18.3 Pourquoi Medallion Architecture (Bronze/Silver/Gold) ?

Ce pattern, popularisé par Databricks, est devenu un standard de facto même en dehors des environnements Lakehouse. Il garantit la traçabilité complète de la donnée, une séparation claire des responsabilités, et facilite le debugging (on sait toujours dans quelle couche le problème est apparu).

### 18.4 Pourquoi dbt pour les transformations plutôt que Spark ?

dbt et Spark ne sont pas concurrents mais complémentaires. Spark excelle sur les traitements distribués, les gros volumes, les jointures complexes hors SQL. dbt excelle sur la modélisation analytique, les tests, la documentation et la collaboration. Ce projet les utilise tous les deux là où chacun brille.

---

## 19. Roadmap V2

Les évolutions prévues pour une V2 cloud-native :

```
☐ Migration Data Warehouse → BigQuery (GCP Free Tier)
☐ Migration Orchestration → Cloud Composer ou Astronomer
☐ Ajout d'une couche streaming avec Apache Kafka
☐ Implémentation Delta Lake / Iceberg pour les tables avec historique
☐ Déploiement Spark sur Dataproc (GCP)
☐ dbt Cloud pour le Slim CI natif
☐ Terraform pour Infrastructure as Code du cloud
☐ Monitoring avec Prometheus + Grafana
☐ Data Catalog avec DataHub ou OpenMetadata
☐ Feature Store simple pour alimenter un modèle ML de prédiction de LTV
```

---

## 20. Auteur et Contact

**[Votre Prénom NOM]**  
Candidat Data Engineer | Passionné par les architectures de données modernes

> Ce projet est ma façon de démontrer concrètement ce que je sais faire.
> Chaque ligne de code, chaque décision d'architecture est expliquée et documentée.
> Je suis disponible pour en discuter en détail à tout moment.

| Canal | Lien |
|---|---|
| 🐙 GitHub | [github.com/votre-username](https://github.com/votre-username) |
| 💼 LinkedIn | [linkedin.com/in/votre-profil](https://linkedin.com/in/votre-profil) |
| 📧 Email | votre.email@example.com |
| 🌐 Portfolio | votre-portfolio.dev |

---

> *"Data Engineering is not just about moving data from A to B.
> It's about building systems that are reliable, observable, and maintainable at scale."*

---

**License MIT** — Libre d'utilisation, modification et distribution avec attribution.
