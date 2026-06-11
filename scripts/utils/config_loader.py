import os
import subprocess
import yaml


def load_env(bucket_name: str):
    """
    Downloads .env from GCS and loads into os.environ.
    bucket_name must always be passed explicitly as a bootstrap argument.
    """
    subprocess.run([
        "gsutil", "cp",
        f"gs://{bucket_name}/config/.env",
        "/tmp/.env"
    ], check=True)

    with open("/tmp/.env", "r") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ[key.strip()] = value.strip()


def load_config(bucket_name: str) -> dict:
    """
    Downloads pipeline_config.yaml from GCS and returns as dict.
    """
    subprocess.run([
        "gsutil", "cp",
        f"gs://{bucket_name}/config/pipeline_config.yaml",
        "/tmp/pipeline_config.yaml"
    ], check=True)

    with open("/tmp/pipeline_config.yaml", "r") as f:
        return yaml.safe_load(f)


def get_pipeline_paths(config: dict, bucket_name: str, run_date: str) -> dict:
    """
    Builds and returns all GCS paths and BQ config needed by pipeline jobs.
    """
    return {
        "bronze_path" : f"gs://{bucket_name}/{config['gcs']['bronze_prefix']}/date={run_date}/",
        "silver_path" : f"gs://{bucket_name}/{config['gcs']['silver_prefix']}/date={run_date}/",
        "gold_path"   : f"gs://{bucket_name}/{config['gcs']['gold_prefix']}/date={run_date}/",
        "bq_dataset"  : config['bigquery']['dataset'],
        "bq_table"    : config['bigquery']['gold_table'],
    }