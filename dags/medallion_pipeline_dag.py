import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator,
)
from airflow.utils.trigger_rule import TriggerRule


# Config
PROJECT_ID   = os.environ.get("GCP_PROJECT_ID")
REGION       = os.environ.get("GCP_REGION")
BUCKET_NAME  = os.environ.get("GCS_BUCKET_NAME")
CLUSTER_NAME = os.environ.get("CLUSTER_NAME")

SCRIPTS_BASE = f"gs://{BUCKET_NAME}/scripts/scripts"
UTILS_ZIP    = f"{SCRIPTS_BASE}/utils.zip"


# Cluster config
CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "e2-standard-4",
        "disk_config": {
            "boot_disk_size_gb": 30,
            "boot_disk_type": "pd-standard",
        },
    },
    "worker_config": {
        "num_instances": 0,
    },
    "software_config": {
        "optional_components": ["JUPYTER"],
        "properties": {
            "dataproc:dataproc.allow.zero.workers": "true",
        },
    },
    "endpoint_config": {
        "enable_http_port_access": True,
    },
    "gce_cluster_config": {
        "internal_ip_only": False,
        "subnetwork_uri": "default",
    },
    "config_bucket": "medallion-pipeline",      # ← Dataproc saves job logs here automatically
}


# PySpark job configs
BRONZE_TO_SILVER_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {
        "main_python_file_uri": f"{SCRIPTS_BASE}/bronze_to_silver.py",
        "python_file_uris"    : [UTILS_ZIP],
        "args"                : [BUCKET_NAME],
    },
}

SILVER_TO_GOLD_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {
        "main_python_file_uri": f"{SCRIPTS_BASE}/silver_to_gold.py",
        "python_file_uris"    : [UTILS_ZIP],
        "args"                : [BUCKET_NAME],
    },
}


# Default args
default_args = {
    "owner"           : "rahul",
    "retries"         : 1,
    "retry_delay"     : timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry"  : False,
}


# DAG
with DAG(
    dag_id="medallion_pipeline",
    default_args=default_args,
    description="Medallion Architecture batch pipeline — Bronze → Silver → Gold",
    schedule_interval="30 0 * * *",
    start_date=datetime(2026, 6, 11),
    catchup=False,
    tags=["medallion", "dataproc", "bigquery"],
) as dag:


    # Task 1: Create Dataproc cluster
    create_cluster = DataprocCreateClusterOperator(
        task_id="create_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        cluster_config=CLUSTER_CONFIG,
        delete_on_error=True,
    )


    # Task 2: Bronze >> Silver
    bronze_to_silver = DataprocSubmitJobOperator(
        task_id="bronze_to_silver",
        project_id=PROJECT_ID,
        region=REGION,
        job=BRONZE_TO_SILVER_JOB,
    )


    # Task 3: Silver >> Gold
    silver_to_gold = DataprocSubmitJobOperator(
        task_id="silver_to_gold",
        project_id=PROJECT_ID,
        region=REGION,
        job=SILVER_TO_GOLD_JOB,
    )


    # Task 4: Delete cluster
    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule=TriggerRule.ALL_DONE,
    )


    # Dependencies
    create_cluster >> bronze_to_silver >> silver_to_gold >> delete_cluster