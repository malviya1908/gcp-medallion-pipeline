#!/bin/bash

# Usage: bash scripts/submit_jobs.sh
# Make sure you have set GCS_BUCKET_NAME in your .env before running
# or export it manually: export GCS_BUCKET_NAME=your-bucket-name

set -e  # stop script if any command fails

BUCKET_NAME=${GCS_BUCKET_NAME}
CLUSTER_NAME=${CLUSTER_NAME}
REGION=${GCP_REGION}

echo "============================================"
echo "Submitting Bronze → Silver job..."
echo "============================================"

gcloud dataproc jobs submit pyspark \
    gs://${BUCKET_NAME}/scripts/scripts/bronze_to_silver.py \
    --cluster=${CLUSTER_NAME} \
    --region=${REGION} \
    --py-files=gs://${BUCKET_NAME}/scripts/scripts/utils.zip \
    -- ${BUCKET_NAME}

echo "Bronze → Silver job completed successfully"

echo "============================================"
echo "Submitting Silver → Gold job..."
echo "============================================"

gcloud dataproc jobs submit pyspark \
    gs://${BUCKET_NAME}/scripts/scripts/silver_to_gold.py \
    --cluster=${CLUSTER_NAME} \
    --region=${REGION} \
    --py-files=gs://${BUCKET_NAME}/scripts/scripts/utils.zip \
    -- ${BUCKET_NAME}
    
echo "Silver → Gold job completed successfully"
echo "============================================"
echo "Pipeline finished!"
echo "============================================"