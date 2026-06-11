# Medallion Pipeline — GCP Batch Data Pipeline

A production-style **3-layer Medallion Architecture** data pipeline built on Google Cloud Platform. It processes retail sales data daily through **Bronze → Silver → Gold** layers, orchestrated by Apache Airflow and executed on Cloud Dataproc using PySpark.

---

## What This Project Does

The pipeline ingests raw synthetic retail sales data, cleans and validates it, then aggregates it into business metrics — all stored in GCS and BigQuery for analytics.

**Data layers:**

| Layer | Format | Description |
|---|---|---|
| Bronze | CSV | Raw sales records, partitioned by date |
| Silver | Parquet | Cleaned, deduplicated, validated data |
| Gold | Parquet + BigQuery | Aggregated revenue/order metrics by date, category, and region |

**Sample aggregation output (Gold):**

| order_date | category | region | total_revenue | total_orders | total_quantity | avg_unit_price |
|---|---|---|---|---|---|---|
| 2026-06-11 | Electronics | Mumbai | 142500.00 | 87 | 112 | 1637.93 |

---

## Architecture

![Architecture](assets/architecture.png)

**Orchestration:** Airflow DAG runs daily at `00:30 UTC` — creates Dataproc cluster → runs jobs → deletes cluster (always, even on failure).

---

## Tech Stack

- **Orchestration:** Apache Airflow (Cloud Composer)
- **Processing:** PySpark on Cloud Dataproc (`e2-standard-4`, single-node)
- **Storage:** Google Cloud Storage (data lake)
- **Warehouse:** BigQuery
- **Data Generation:** Pandas
- **Config:** YAML + `.env`
- **Notifications:** Gmail (job success/failure emails)

---

## Project Structure

```
01_Medallion_pipeline/
├── config/
│   └── pipeline_config.yaml        # GCS paths, BQ table names, data quality rules
├── dags/
│   └── medallion_pipeline_dag.py   # Airflow DAG definition
├── data_generator/
│   └── generate_sales_data.py      # Synthetic data generator (uploads to Bronze)
├── notebooks/
│   └── medallion_pipeline.ipynb    # Interactive notebook for local testing
├── scripts/
│   ├── bronze_to_silver.py         # PySpark job: Bronze → Silver
│   ├── silver_to_gold.py           # PySpark job: Silver → Gold
│   ├── create_cluster.sh           # One-time Dataproc cluster creation
│   ├── create_bq_dataset.sh        # One-time BigQuery dataset creation
│   ├── submit_jobs.sh              # Manual job submission (without Airflow)
│   └── utils/
│       ├── config_loader.py        # Bootstraps .env + YAML config from GCS
│       ├── logger.py               # Centralized stdout logger (Cloud Logging)
│       └── email_notifier.py       # Gmail notifications on stage completion
```

---

## Prerequisites

- GCP project with billing enabled
- APIs enabled: Dataproc, BigQuery, Cloud Storage, Cloud Composer
- A GCS bucket (e.g., `medallion-pipeline`)
- `gcloud` CLI authenticated (`gcloud auth login`)
- Python 3.8+, `pandas`, `google-cloud-storage` (for data generator)

---

## Setup & Execution

### 1. Configure environment variables

Create a `.env` file (do not commit this):

```bash
GCP_PROJECT_ID=your-project-id
GCP_REGION=us-central1
GCS_BUCKET_NAME=medallion-pipeline
CLUSTER_NAME=medallion-cluster
BQ_DATASET=medallion_pipeline
BQ_LOCATION=US
GMAIL_USER=your-email@gmail.com
GMAIL_APP_PASSWORD=your-app-password
```

### 2. Upload config and scripts to GCS

```bash
gsutil cp config/pipeline_config.yaml gs://$GCS_BUCKET_NAME/config/
gsutil cp .env gs://$GCS_BUCKET_NAME/config/
gsutil cp scripts/bronze_to_silver.py gs://$GCS_BUCKET_NAME/scripts/scripts/
gsutil cp scripts/silver_to_gold.py gs://$GCS_BUCKET_NAME/scripts/scripts/
gsutil cp scripts/utils.zip gs://$GCS_BUCKET_NAME/scripts/scripts/
```

### 3. Create BigQuery dataset

```bash
source .env
bash scripts/create_bq_dataset.sh
```

### 4. Generate sample data (Bronze layer)

```bash
python data_generator/generate_sales_data.py
```

### 5a. Run via Airflow (recommended)

Upload the DAG to your Cloud Composer environment:

```bash
gsutil cp dags/medallion_pipeline_dag.py gs://<composer-bucket>/dags/
```

Set the environment variables in Composer, then trigger the DAG from the Airflow UI.

### 5b. Run manually (without Airflow)

```bash
source .env

# Create cluster
bash scripts/create_cluster.sh

# Submit PySpark jobs
bash scripts/submit_jobs.sh

# Delete cluster when done
gcloud dataproc clusters delete $CLUSTER_NAME --region=$GCP_REGION
```

---

## Data Quality Checks

Defined in `config/pipeline_config.yaml` and enforced at each layer:

**Silver:**
- All required columns must be present
- `order_id`, `order_date`, `unit_price`, `quantity` must not be null
- Negative/zero quantities and prices are filtered out
- Duplicate `order_id` rows are removed

**Gold:**
- All aggregation columns must be present
- `total_revenue` must be greater than 0
- All product categories must be represented

---

## Key Design Decisions

- **Bootstrap config pattern:** Bucket name is the only argument passed to PySpark jobs — they pull `.env` and `pipeline_config.yaml` directly from GCS at runtime.
- **Idempotent writes:** All outputs use `mode="overwrite"`, so the pipeline is safe to rerun for the same date.
- **Cluster auto-cleanup:** `TriggerRule.ALL_DONE` ensures the Dataproc cluster is always deleted, even if a job fails — avoiding unnecessary costs.
- **Dual Gold output:** Aggregated data is written to both GCS (for archival/reprocessing) and BigQuery (for BI/analytics queries).
- **Job logs in GCS:** `config_bucket` in the cluster config routes all Dataproc job logs to `gs://medallion-pipeline/` automatically via Cloud Logging.
