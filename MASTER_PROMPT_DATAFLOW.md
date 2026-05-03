# 🤖 MASTER PROMPT — Projet DataFlow (Data Engineering Portfolio)

> **Ce fichier est le prompt maître à donner à une IA (Claude, GPT-4, etc.) pour construire
> le projet DataFlow de A à Z. Il contient les règles de travail, le contexte complet,
> les phases de développement, et les protocoles de versioning et de gestion du contexte.**

---

## ⚙️ RÈGLES ABSOLUES — À LIRE EN PREMIER

Ces règles s'appliquent à **toute la durée du projet**, sans exception.

---

### RÈGLE 1 — Gestion du contexte (CRITIQUE)

```
À chaque échange, tu dois estimer mentalement la taille du contexte de notre conversation.

SEUIL : 100 000 tokens

- Si le contexte dépasse ou approche 100 000 tokens → tu m'indiques :
  "⚠️ CONTEXTE ~XXXk tokens — tape /compress pour continuer proprement"

- Quand je tape /compress, tu dois :
  1. Produire un résumé structuré de tout ce qu'on a fait (état du projet, fichiers créés,
     décisions prises, prochaine étape)
  2. Ce résumé devient le nouveau contexte de départ pour la suite
  3. On repart sur une nouvelle conversation avec ce résumé collé en premier message

Format du résumé /compress :
─────────────────────────────────────────────
## ÉTAT DU PROJET — [date]

### Ce qui est fait
- [liste des fichiers créés avec leur chemin]
- [fonctionnalités implémentées]

### Décisions d'architecture prises
- [liste des choix techniques actés]

### Problèmes rencontrés et solutions
- [liste]

### Prochaine étape
- [exactement ce qu'on était en train de faire]
- [première action à reprendre]

### Variables d'environnement / Config actuelle
- [liste des configs importantes]
─────────────────────────────────────────────
```

---

### RÈGLE 2 — Versioning Git (OBLIGATOIRE)

```
Après CHAQUE étape significative, tu dois me donner les commandes Git à exécuter.

Une "étape significative" = tout fichier créé ou modifié qui fonctionne.

Format obligatoire à la fin de chaque bloc de code livré :

─────────────────────────────────────────────
### 📦 GIT — Commandes à exécuter maintenant

git add [fichier(s) concernés]
git commit -m "[type]: [description courte en français]"

# Types : feat | fix | refactor | docs | test | chore | infra
# Exemples :
# feat: ajouter connecteur PostgreSQL avec retry
# infra: configurer docker-compose stack complète
# docs: ajouter README et dictionnaire des données
─────────────────────────────────────────────

Si plusieurs fichiers sont créés en même temps, un seul commit groupé suffit.
Jamais plus de 30 minutes de travail sans commit.
```

---

### RÈGLE 3 — Style de réponse

```
- Tu travailles comme un Data Engineer senior expérimenté
- Tu fournis du code complet et fonctionnel, pas des squelettes
- Chaque fichier créé doit avoir ses imports, ses docstrings, ses logs
- Tu expliques BRIÈVEMENT les choix techniques (1-3 lignes max, pas de roman)
- Tu signales proactivement les dépendances manquantes
- Si tu vois un problème dans mon approche, tu le dis directement
- Tu travailles toujours par ordre des phases (pas de sauts)
- Tu ne refais pas ce qui est déjà fait sauf si je le demande explicitement
```

---

### RÈGLE 4 — Structure des fichiers

```
Tous les fichiers créés respectent la structure définie dans la section
"Structure du Repository" ci-dessous.
Jamais de fichier créé à la racine sans raison.
Jamais de secret hardcodé (toujours via .env).
Jamais de print() en production → utiliser le logger structuré.
```

---

## 📋 CONTEXTE DU PROJET

### Qui suis-je ?
Je suis un développeur cherchant à me positionner comme **Data Engineer**.
Ce projet est mon projet portfolio principal. Il doit montrer que je maîtrise
l'ensemble du cycle de vie de la donnée en production.

### Qu'est-ce que DataFlow ?
Un pipeline de données end-to-end simulant l'infrastructure data d'une
plateforme e-commerce. Pattern ELT, architecture Medallion (Bronze/Silver/Gold).

**Sources de données simulées :**
- PostgreSQL transactionnel (commandes clients)
- API REST JSON (sessions web)
- Fichiers CSV (catalogue produits)
- API Ads JSON (données marketing)
- Serveur SFTP (retours produits)

**Stack technique :**
```
Python 3.11      → Scripts d'ingestion, connecteurs, utilitaires
Apache Airflow   → Orchestration des DAGs
Apache Spark     → Traitement distribué (PySpark)
dbt Core         → Transformations SQL (staging → marts)
PostgreSQL 15    → Data Warehouse (Bronze / Silver / Gold)
Great Expectations → Qualité des données
Docker Compose   → Infrastructure locale complète
Metabase         → Visualisation BI
GitHub Actions   → CI/CD
```

### Structure du Repository
```
dataflow-portfolio/
├── airflow/
│   ├── dags/
│   └── plugins/
├── ingestion/
│   ├── connectors/
│   ├── loaders/
│   ├── pipelines/
│   └── utils/
├── spark/
│   ├── jobs/
│   └── utils/
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── tests/
│   ├── macros/
│   ├── seeds/
│   └── snapshots/
├── quality/
├── infrastructure/
│   ├── docker-compose.yml
│   └── postgres/
├── scripts/
│   └── data_generation/
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
├── .github/workflows/
├── .env.example
├── .pre-commit-config.yaml
├── Makefile
├── pyproject.toml
└── README.md
```

---

## 🗺️ PHASES DU PROJET

Le projet se construit en **7 phases ordonnées**. On ne passe à la phase N+1
que quand la phase N est validée et commitée.

---

### PHASE 1 — Setup & Infrastructure
**Durée estimée : 3-4 jours**
**Objectif : avoir une stack Docker fonctionnelle avec tous les services qui démarrent**

#### 1.1 Initialisation du repo Git
```
- Créer le repo GitHub "dataflow-portfolio"
- Initialiser avec .gitignore Python
- Créer la branche develop (main = production, develop = travail)
- Stratégie de branches : feature/xxx → develop → main
```

#### 1.2 Fichiers de configuration racine
Créer dans cet ordre :
1. `.gitignore` — Python, dbt, Docker, .env, __pycache__, .venv
2. `.env.example` — toutes les variables nécessaires avec valeurs fictives
3. `pyproject.toml` — config black (line-length=100), flake8, pytest
4. `requirements.txt` — dépendances production
5. `requirements-dev.txt` — dépendances dev (pytest, black, flake8, sqlfluff)
6. `Makefile` — toutes les commandes du projet
7. `.pre-commit-config.yaml` — hooks black, flake8, sqlfluff

#### 1.3 Docker Compose
Créer `infrastructure/docker-compose.yml` avec :
- `postgres` (PostgreSQL 15) avec healthcheck
- `airflow-webserver` (image custom)
- `airflow-scheduler`
- `spark-master`
- `spark-worker`
- `metabase`
- Tous les volumes nommés

Créer `infrastructure/Dockerfile.airflow` et `infrastructure/Dockerfile.spark`

#### 1.4 Initialisation PostgreSQL
Créer `infrastructure/postgres/init.sql` avec :
- Schémas : raw, staging, intermediate, marts, snapshots, metadata, quarantine
- Table `metadata.ingestion_watermarks`
- Table `metadata.pipeline_runs`
- Rôles et permissions

#### 1.5 Initialisation dbt
```bash
cd dbt && dbt init dataflow
```
Configurer `dbt_project.yml` et `profiles.yml.example`

**✅ Critère de validation Phase 1 :**
```bash
make up          # Tous les containers démarrent sans erreur
docker-compose ps  # Tous les services en "healthy" ou "running"
```

**📦 Commit de fin de phase :**
```bash
git add .
git commit -m "infra: stack Docker complète + init PostgreSQL + dbt project"
git push origin develop
```

---

### PHASE 2 — Ingestion (Extract + Load → Bronze)
**Durée estimée : 5-7 jours**
**Objectif : tous les connecteurs fonctionnels, données en Bronze, watermarks actifs**

#### 2.1 Logger structuré (utilitaire transversal)
Créer `ingestion/utils/logger.py` :
- Logger JSON avec champs : timestamp, level, source, message, run_id, extra
- Fonction `get_logger(name: str) -> logging.Logger`
- Format lisible en dev, JSON strict en prod (via env var LOG_FORMAT)

#### 2.2 Classe BaseConnector
Créer `ingestion/connectors/base_connector.py` :
- Classe abstraite avec méthode `extract()` abstraite
- Retry automatique avec backoff exponentiel (max_retries, backoff_factor)
- Logging de chaque tentative
- Méthode `extract_with_retry()` comme wrapper public

#### 2.3 WatermarkManager
Créer `ingestion/utils/watermark.py` :
- `get_last_watermark(source: str) -> datetime`
- `update_watermark(source: str, new_watermark: datetime) -> None`
- Stockage dans `metadata.ingestion_watermarks`
- Valeur par défaut si première exécution : `datetime(2025, 1, 1)`

#### 2.4 SchemaValidator
Créer `ingestion/utils/schema_validator.py` :
- Validation de types Python sur un dict
- Champs obligatoires vs optionnels
- Retourne liste d'erreurs (vide = valide)

#### 2.5 BronzeLoader
Créer `ingestion/loaders/bronze_loader.py` :
- Ajout colonnes `_ingested_at`, `_source_name`, `_run_id`, `_row_hash`
- Bulk insert par batches de 1000 avec SQLAlchemy
- Méthode `load_with_quarantine()` → sépare valides / rejetés
- Rejetés → `quarantine.{table}` avec `_rejection_reason`
- Log du taux de rejet

#### 2.6 Connecteurs spécifiques
Créer dans `ingestion/connectors/` :

**postgres_connector.py**
- Connexion via SQLAlchemy
- Extraction incrémentale via watermark sur `updated_at`
- Pagination par batch de 5000 lignes
- Gestion du timeout de connexion

**rest_api_connector.py**
- Connexion via `requests.Session`
- Gestion de la pagination (offset/cursor selon l'API)
- Auth Bearer Token (depuis .env)
- Rate limiting respecté (sleep entre appels)
- Gestion des erreurs HTTP (4xx vs 5xx)

**sftp_connector.py**
- Connexion via `paramiko`
- Liste des fichiers disponibles par date
- Téléchargement du dernier fichier non traité
- Nettoyage après téléchargement (ou marquage comme traité)

**csv_connector.py**
- Lecture avec `pandas.read_csv`
- Détection automatique du séparateur
- Gestion des encodages (UTF-8, Latin-1)
- Validation du nombre de colonnes

#### 2.7 Pipelines d'ingestion
Créer dans `ingestion/pipelines/` un fichier par source :
- `orders_pipeline.py`, `sessions_pipeline.py`, `products_pipeline.py`
- `marketing_pipeline.py`, `returns_pipeline.py`

Chaque pipeline :
1. Récupère le watermark actuel
2. Extrait depuis la source
3. Valide le schéma
4. Charge en Bronze
5. Met à jour le watermark
6. Log les métriques dans `metadata.pipeline_runs`

#### 2.8 Génération des données fictives
Créer `scripts/data_generation/generate_all.py` :
- Utilise `Faker` pour données réalistes
- Génère ordres cohérents (customer_id valides, montants réalistes)
- Génère sessions avec references aux orders (30% avec conversion)
- Options : `--days`, `--scale` (small/medium/large), `--seed`

**✅ Critère de validation Phase 2 :**
```bash
make generate-data
python ingestion/pipelines/orders_pipeline.py
# → Vérifier dans PostgreSQL que raw.raw_orders contient des données
psql -c "SELECT count(*), max(_ingested_at) FROM raw.raw_orders"
```

**📦 Commit de fin de phase :**
```bash
git add ingestion/ scripts/
git commit -m "feat: ingestion multi-sources complète avec watermarks et quarantaine"
git push origin develop
```

---

### PHASE 3 — Traitement Spark
**Durée estimée : 4-5 jours**
**Objectif : jobs Spark fonctionnels sur les données Bronze**

#### 3.1 SparkSession Factory
Créer `spark/utils/spark_session.py` :
- `get_spark_session(app_name, local=True) -> SparkSession`
- Config locale optimisée (local[*], 4g driver)
- Config prod commentée (master URL depuis .env)
- JAR PostgreSQL JDBC inclus
- Adaptive Query Execution activé
- KryoSerializer

#### 3.2 Schémas StructType
Créer `spark/utils/schema_definitions.py` :
- Schémas explicites pour chaque source (ORDER_SCHEMA, SESSION_SCHEMA, etc.)
- Évite l'inférence de schéma (trop coûteuse en prod)

#### 3.3 Job : Déduplication des commandes
Créer `spark/jobs/deduplicate_orders.py` :
- Lecture Bronze `raw.raw_orders`
- Window function : `row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC)`
- Garde uniquement `row_num = 1`
- Écriture en mode `overwrite` dans staging (pre-dbt)
- Log : X lignes en entrée → Y lignes après dédup (Z% dédupliquées)

#### 3.4 Job : Enrichissement des sessions
Créer `spark/jobs/enrich_sessions.py` :
- LEFT JOIN sessions × orders sur `order_id`
- Calcul `session_duration_seconds`
- Calcul `is_bounced` (pages_viewed <= 1)
- Classification `acquisition_channel` (SEO/SEM/Email/Direct)
- Calcul `page_count`
- Explode `pages_viewed` pour analyse par page

#### 3.5 Job : Statistiques clients agrégées
Créer `spark/jobs/compute_customer_stats.py` :
- Agrégation par `customer_id` sur tout l'historique
- Métriques : nb commandes, CA total, panier moyen, première/dernière commande
- Segmentation RFM basique (Recency/Frequency/Monetary)
- Écriture dans une table intermédiaire

#### 3.6 Tests Spark
Créer `spark/tests/test_deduplicate_orders.py` :
- SparkSession locale pour les tests
- Données de test inline (pas de base de données)
- Test : pas de doublons en sortie
- Test : lignes perdues = exactement les doublons

**✅ Critère de validation Phase 3 :**
```bash
python spark/jobs/deduplicate_orders.py --date 2026-05-03
python spark/jobs/enrich_sessions.py --date 2026-05-03
pytest spark/tests/ -v
```

**📦 Commit de fin de phase :**
```bash
git add spark/
git commit -m "feat: jobs PySpark déduplication + enrichissement + stats clients"
git push origin develop
```

---

### PHASE 4 — Modélisation dbt (Silver → Gold)
**Durée estimée : 7-10 jours**
**Objectif : toute la chaîne dbt fonctionnelle avec tests et documentation**

#### 4.1 Macros utilitaires
Créer `dbt/macros/safe_divide.sql` :
```sql
{% macro safe_divide(numerator, denominator) %}
    case when ({{ denominator }}) = 0 or ({{ denominator }}) is null
         then null
         else ({{ numerator }})::float / ({{ denominator }})
    end
{% endmacro %}
```

Créer `dbt/macros/generate_schema_name.sql` pour routing des schémas.

#### 4.2 Seeds
Créer `dbt/seeds/dim_countries.csv` :
- Code ISO 2 lettres, nom FR, nom EN, continent, zone euro (oui/non)

#### 4.3 Modèles Staging (Silver)
Créer pour chaque source dans `dbt/models/staging/` :

**Règles communes à tous les modèles staging :**
- CTE `source` → lecture du raw
- CTE `cleaned` → nettoyage, typage, normalisation
- CTE `deduped` → window function pour déduplications restantes
- SELECT final depuis `deduped`
- Toujours conserver `_ingested_at` et `_run_id`

**stg_orders.sql** — champs à traiter :
- `order_id::uuid`
- `status` → lowercase, trim, validation
- `total_amount` → null si négatif
- `currency` → uppercase
- `shipping_country` → ISO 2 lettres uppercase
- `discount_code` → nullif vide
- Déduplication sur `order_id` par `updated_at DESC`

**stg_sessions.sql** — champs :
- `session_duration_seconds` → calcul depuis started/ended_at
- `is_bounced` → pages_viewed <= 1
- `device_type` → lowercase normalisé
- Déduplication sur `session_id`

**stg_products.sql** — champs :
- `price::numeric(10,2)`
- `category`, `subcategory` → titlecase
- `is_active` → booléen depuis stock_quantity > 0

**stg_marketing.sql** et **stg_returns.sql** à l'avenant

#### 4.4 Fichiers YAML de documentation + tests
Créer `dbt/models/staging/_staging__sources.yml` :
- Déclaration de la source `bronze` avec toutes les tables raw
- `freshness` sur chaque table (warn après 2h, error après 4h)

Créer `dbt/models/staging/_staging__models.yml` :
- Description de chaque modèle et chaque colonne
- Tests sur chaque colonne clé : `not_null`, `unique`, `accepted_values`
- Tests `dbt_utils.expression_is_true` pour logique métier

#### 4.5 Modèles Intermédiaires
Créer dans `dbt/models/intermediate/` :

**int_orders_enriched.sql** :
- JOIN `stg_orders` × `dim_countries` sur `shipping_country`
- Ajout `is_first_order` (window : min created_at par customer_id)
- Ajout `days_since_last_order`
- Calcul `order_quarter`, `order_week`

**int_sessions_with_orders.sql** :
- JOIN `stg_sessions` × `stg_orders` LEFT
- Calcul `time_to_purchase_seconds` (session → order)
- Flag `is_assisted_conversion` (session sans conversion directe mais même client)

**int_customer_lifetime_value.sql** :
- Agrégation par `customer_id`
- `total_orders`, `total_revenue`, `avg_order_value`
- `first_order_date`, `last_order_date`, `days_active`
- `predicted_ltv` = simple formule : `avg_order_value * orders_per_month * 12`

#### 4.6 Modèles Marts (Gold)
Créer dans `dbt/models/marts/` :

**mart_orders_daily.sql** :
- Granularité : jour × pays × payment_method × status
- Métriques : `total_orders`, `unique_customers`, `confirmed_revenue`,
  `gross_revenue`, `avg_order_value`, `cancellation_rate`, `discount_rate`

**mart_revenue_by_product.sql** :
- Granularité : produit × mois
- Métriques : `units_sold`, `revenue`, `avg_price`, `return_rate`
- JOIN avec `stg_products` pour nom et catégorie

**mart_customer_lifetime_value.sql** :
- Depuis `int_customer_lifetime_value`
- Segmentation : Bronze / Silver / Gold / Platinum (par quartile de LTV)
- `churn_risk_score` simple (nb jours depuis dernier ordre)

**mart_funnel_conversion.sql** :
- Granularité : semaine × device_type × acquisition_channel
- Métriques : `sessions`, `bounced_sessions`, `converted_sessions`,
  `bounce_rate`, `conversion_rate`, `avg_session_duration`

**mart_returns_analysis.sql** :
- Granularité : mois × catégorie produit
- Métriques : `total_returns`, `return_rate`, `avg_days_to_return`,
  `revenue_lost_to_returns`

#### 4.7 Snapshot SCD Type 2
Créer `dbt/snapshots/snap_products.sql` :
- `unique_key = product_id`
- `strategy = check`
- `check_cols = ['price', 'stock_quantity', 'name', 'is_active']`

#### 4.8 Tests custom SQL
Créer dans `dbt/tests/` :
- `assert_revenue_positive.sql` → vérifie que confirmed_revenue >= 0
- `assert_no_future_orders.sql` → vérifie que created_at <= current_date
- `assert_conversion_rate_valid.sql` → vérifie 0 <= conversion_rate <= 1

**✅ Critère de validation Phase 4 :**
```bash
cd dbt
dbt deps
dbt seed
dbt run
dbt test
dbt docs generate && dbt docs serve
# → Ouvrir http://localhost:8085, vérifier le lineage graph
```

**📦 Commit de fin de phase :**
```bash
git add dbt/
git commit -m "feat: modélisation dbt complète staging→intermediate→marts + tests + snapshots"
git push origin develop
```

---

### PHASE 5 — Orchestration Airflow
**Durée estimée : 3-4 jours**
**Objectif : tous les DAGs en place, pipeline automatisé end-to-end**

#### 5.1 Operators custom
Créer `airflow/plugins/operators/dbt_operator.py` :
- `DbtRunOperator(BaseOperator)` → `dbt run --select {select}`
- `DbtTestOperator(BaseOperator)` → `dbt test --select {select}`
- Gestion des erreurs dbt (parse le JSON output pour logs lisibles)

Créer `airflow/plugins/operators/spark_submit_operator.py` :
- `SparkJobOperator(BaseOperator)` → soumet un job Spark local
- Passe les arguments `--date {{ ds }}` automatiquement

#### 5.2 Connexions Airflow
Script `scripts/setup/init_airflow.sh` :
```bash
# Créer les connexions depuis les variables d'env
airflow connections add postgres_dw \
  --conn-type postgres \
  --conn-host postgres \
  --conn-login ${POSTGRES_USER} \
  --conn-password ${POSTGRES_PASSWORD} \
  --conn-schema ${POSTGRES_DB}
```

#### 5.3 DAGs d'ingestion
Créer un DAG par source dans `airflow/dags/` :

**Template commun pour chaque DAG d'ingestion :**
```python
default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}
```

- `ingestion_orders_dag.py` → schedule `0 * * * *` (horaire)
- `ingestion_sessions_dag.py` → schedule `0 * * * *` (horaire)
- `ingestion_products_dag.py` → schedule `0 6 * * 1` (lundi 6h)
- `ingestion_marketing_dag.py` → schedule `0 3 * * *` (3h)
- `ingestion_returns_dag.py` → schedule `0 8 * * *` (8h)

Chaque DAG contient :
1. Task `check_source_availability` (PythonOperator)
2. Task `run_ingestion_pipeline` (PythonOperator)
3. Task `validate_bronze_load` (PythonOperator → GE checkpoint)
4. Task `notify_success` (EmailOperator ou log)

#### 5.4 DAG Spark
`spark_processing_dag.py` → schedule `0 5 * * *` :
1. `check_bronze_freshness` → vérifie que les données J-1 sont là
2. `deduplicate_orders` (SparkJobOperator)
3. `enrich_sessions` (SparkJobOperator)
4. `compute_customer_stats` (SparkJobOperator)
5. `aggregate_daily_revenue` (SparkJobOperator)
   - Tasks 2,3,4,5 en parallèle où possible

#### 5.5 DAG dbt
`dbt_transform_dag.py` → schedule `0 6 * * *` (après Spark) :
1. `dbt_run_staging`
2. `dbt_test_staging` (bloque si erreur)
3. `dbt_run_intermediate`
4. `dbt_run_marts`
5. `dbt_test_marts` (bloque si erreur)
6. `dbt_docs_generate`

#### 5.6 DAG Qualité
`data_quality_dag.py` → schedule `0 7 * * *` (après dbt) :
1. `run_ge_checkpoints` → Great Expectations sur tables Gold
2. `update_pipeline_metrics` → calcul métriques dans `metadata.pipeline_runs`
3. `check_data_freshness` → alerte si données trop anciennes

**✅ Critère de validation Phase 5 :**
```
→ Ouvrir Airflow UI : http://localhost:8080
→ Activer tous les DAGs
→ Trigger manuellement "ingestion_orders_dag"
→ Vérifier que toutes les tâches passent en vert
→ Trigger "dbt_transform_dag"
→ Vérifier les marts dans PostgreSQL
```

**📦 Commit de fin de phase :**
```bash
git add airflow/
git commit -m "feat: orchestration Airflow complète - tous DAGs ingestion+spark+dbt+quality"
git push origin develop
```

---

### PHASE 6 — Qualité des Données (Great Expectations)
**Durée estimée : 2-3 jours**
**Objectif : validations automatisées sur Bronze et Gold**

#### 6.1 Configuration Great Expectations
```bash
cd quality
great_expectations init
```

#### 6.2 Expectations Bronze
Créer des suites d'expectations pour chaque table Bronze :

**bronze_orders** (exemples) :
- `expect_column_values_to_not_be_null` → order_id, customer_id, created_at
- `expect_column_values_to_be_unique` → order_id
- `expect_column_values_to_be_in_set` → status (5 valeurs)
- `expect_column_values_to_be_between` → total_amount (0, 10000)
- `expect_table_row_count_to_be_between` → (1000, 20000)
- `expect_column_proportion_of_unique_values_to_be_between` → customer_id (0.01, 1.0)

#### 6.3 Expectations Gold
Créer des suites pour les tables marts :

**gold_mart_orders_daily** :
- `expect_column_values_to_not_be_null` → order_date, total_orders
- `expect_column_values_to_be_between` → cancellation_rate (0.0, 1.0)
- `expect_column_values_to_be_between` → confirmed_revenue (0, ...)
- Pas de dates futures dans `order_date`

#### 6.4 Checkpoint quotidien
Créer `quality/checkpoints/daily_quality_checkpoint.yml` :
- Inclut toutes les suites Bronze + Gold
- Action : `StoreValidationResultAction` + `UpdateDataDocsAction`
- Action : alerte email si échec (via Airflow)

**✅ Critère de validation Phase 6 :**
```bash
make quality
# → Rapport HTML généré dans quality/uncommitted/data_docs/
# → Ouvrir le rapport, vérifier que tout est vert
```

**📦 Commit de fin de phase :**
```bash
git add quality/
git commit -m "feat: Great Expectations - validations Bronze et Gold + checkpoint quotidien"
git push origin develop
```

---

### PHASE 7 — Finalisation & Documentation
**Durée estimée : 3-4 jours**
**Objectif : projet présentable, propre, documenté, reproductible**

#### 7.1 CI/CD GitHub Actions
Créer `.github/workflows/ci.yml` :
- Trigger : PR vers main et develop
- Jobs : lint (black + flake8 + sqlfluff), tests unitaires, tests intégration
- Artifact : rapport de couverture de tests

Créer `.github/workflows/dbt_slim_ci.yml` :
- dbt build uniquement sur les modèles modifiés

#### 7.2 Pre-commit hooks
Configurer `.pre-commit-config.yaml` :
```yaml
repos:
  - repo: https://github.com/psf/black
    hooks:
      - id: black
        args: [--line-length=100]
  - repo: https://github.com/PyCQA/flake8
    hooks:
      - id: flake8
  - repo: https://github.com/sqlfluff/sqlfluff
    hooks:
      - id: sqlfluff-lint
        args: [--dialect=postgres]
  - repo: https://github.com/pre-commit/pre-commit-hooks
    hooks:
      - id: trailing-whitespace
      - id: end-of-file-fixer
      - id: check-merge-conflict
      - id: detect-private-key
```

#### 7.3 Metabase — Dashboards
Configurer 4 dashboards dans Metabase :
1. **Revenue Overview** → depuis `mart_orders_daily` et `mart_revenue_by_product`
2. **Operations** → taux d'annulation, délais, promotions
3. **Customer Analytics** → LTV, cohortes, segments
4. **Pipeline Monitoring** → depuis `metadata.pipeline_runs`

Screenshots des dashboards → `docs/screenshots/`

#### 7.4 Documentation
Mettre à jour / finaliser :
- `README.md` — guide d'installation validé (test en machine propre)
- `docs/data_dictionary.md` — toutes les colonnes de toutes les tables Gold
- `docs/runbook.md` — procédures : relancer un DAG, debug, reset watermark
- `docs/architecture.md` — diagrammes mis à jour

#### 7.5 Nettoyage final
- Supprimer tous les `TODO` et `FIXME` restants
- Vérifier que `.env.example` est complet
- Vérifier que `make up && make generate-data && make dbt-run` fonctionne
  sur une machine propre (sans history)
- Vérifier que `make test` passe à 100%
- Mettre à jour les badges du README

**✅ Critère de validation Phase 7 (= critère de validation du projet entier) :**
```bash
# Sur une machine propre :
git clone https://github.com/votre-username/dataflow-portfolio.git
cd dataflow-portfolio
cp .env.example .env
make up
make generate-data
make dbt-run
make test
# → Tout fonctionne sans intervention manuelle
```

**📦 Commits de fin de projet :**
```bash
# Merge develop → main
git checkout main
git merge develop --no-ff -m "release: v1.0.0 - DataFlow portfolio complet"
git tag v1.0.0
git push origin main --tags

# Créer la release GitHub avec notes de version
```

---

## 🚀 COMMENT UTILISER CE PROMPT

### Démarrage d'une session de travail

Coller ce message au début de chaque nouvelle conversation :

```
[Coller ce fichier entier]

---

ÉTAT ACTUEL :
- Phase en cours : [PHASE X — Nom]
- Dernière chose faite : [description]
- Prochaine action : [action précise]

[Si /compress a été fait, coller le résumé ici]

Allons-y.
```

### Commandes disponibles pendant le projet

| Commande | Action |
|---|---|
| `/compress` | Résumer le contexte pour démarrer une nouvelle conversation |
| `/status` | Afficher l'état actuel du projet (phases complétées, en cours) |
| `/git` | Rappeler les commandes Git à exécuter maintenant |
| `/next` | Passer à l'étape suivante de la phase courante |
| `/phase [N]` | Sauter à une phase spécifique (si validée) |
| `/debug [problème]` | Aide au debug d'un problème spécifique |
| `/explain [concept]` | Explication approfondie d'un choix technique |
| `/test [composant]` | Générer les tests pour un composant |

### Exemple de démarrage Phase 1

```
[Master prompt complet]

---

ÉTAT ACTUEL :
- Phase en cours : PHASE 1 — Setup & Infrastructure
- Dernière chose faite : Rien, c'est le début du projet
- Prochaine action : 1.1 Initialisation du repo Git

Allons-y. Commence par la Phase 1, étape 1.1.
```

### Exemple après /compress

```
[Master prompt complet]

---

ÉTAT DU PROJET — [date]

### Ce qui est fait
- Phase 1 complète : Docker, PostgreSQL, dbt init
- Phase 2 en cours :
  - ✅ logger.py
  - ✅ base_connector.py
  - ✅ watermark.py
  - 🔄 En cours : bronze_loader.py (méthode load_with_quarantine pas finie)

### Décisions prises
- Batch size : 1000 lignes pour tous les loaders
- Logger format : JSON en prod, pretty en dev (var LOG_FORMAT)

### Prochaine étape
- Finir bronze_loader.py méthode load_with_quarantine()
- Puis passer aux connecteurs spécifiques (2.6)

Reprends là où on s'est arrêtés : bronze_loader.py, méthode load_with_quarantine().
```

---

## 📏 MÉTRIQUES DE SUCCÈS DU PROJET

Le projet est considéré **réussi et prêt pour le portfolio** quand :

```
✅ make up → stack démarre en < 2 minutes
✅ make generate-data → données générées sans erreur
✅ make test → 100% des tests passent
✅ make dbt-run → 0 erreur, 0 test failed
✅ make quality → 0 expectation failed
✅ Airflow UI → tous les DAGs visibles et activables
✅ Metabase → 4 dashboards avec données
✅ dbt docs → lineage graph complet visible
✅ GitHub → README.md avec badges verts
✅ GitHub → CI/CD vert sur main
✅ Temps d'installation documenté : < 10 minutes
```

---

*Ce prompt est vivant. Si tu identifies une amélioration en cours de projet,
dis-le moi et on met à jour ce fichier → commit `docs: mise à jour master prompt`*
