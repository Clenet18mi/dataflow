# 🚀 DataFlow — End-to-End Data Engineering Pipeline

Portfolio project demonstrating production-grade Data Engineering skills: ingestion → processing → modeling → quality → visualization.

## 🛠️ Stack Technique
- **Python 3.11** (Ingestion & Pipelines)
- **Apache Airflow 2.8** (Orchestration)
- **Apache Spark 3.5** (Processing)
- **dbt Core 1.7** (Transformation)
- **PostgreSQL 15** (Data Warehouse)
- **Great Expectations** (Data Quality)
- **Docker Compose** (Infrastructure)
- **Metabase** (BI Visualization)

## 🏗️ Architecture
The project follows the **Medallion Architecture**:
- **Bronze (Raw):** Untouched data from sources (PostgreSQL, API, CSV, SFTP).
- **Silver (Staging):** Cleaned, deduplicated, and enriched data (Spark & dbt staging).
- **Gold (Marts):** Final analytical tables ready for BI (dbt marts).

## 🚀 Installation & Start

1. **Clone the repo:**
   ```bash
   git clone https://github.com/votre-username/dataflow-portfolio.git
   cd dataflow-portfolio
   ```

2. **Setup environment:**
   ```bash
   cp .env.example .env
   # Edit .env if needed
   ```

3. **Start the stack:**
   ```bash
   make up
   ```

4. **Generate data:**
   ```bash
   make generate-data
   ```

5. **Run the pipeline:**
   Trigger the DAGs in Airflow (http://localhost:8080) or run manually:
   ```bash
   make dbt-run
   ```

## 📊 Dashboards
Metabase is available at http://localhost:3000.
- **Revenue Overview:** KPIs on sales and orders.
- **Customer Analytics:** LTV and segmentation.
- **Pipeline Health:** Monitoring of ingestion and processing runs.

## 🧪 Tests
```bash
make test
make lint
```
