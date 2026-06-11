#!/bin/bash

# Load config from .env
# Run: source .env before running this script
# Or set these variables manually

gcloud dataproc clusters create ${CLUSTER_NAME} \
    --project=${GCP_PROJECT_ID} \
    --region=${GCP_REGION} \
    --single-node \
    --master-machine-type=e2-standard-2 \
    --master-boot-disk-size=30GB \
    --optional-components=JUPYTER \
    --enable-component-gateway \
    --subnet=default \
    --no-address


