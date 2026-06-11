#!/bin/bash

# Load env variables
# Run: source .env before running this script

bq --location=${BQ_LOCATION} mk --dataset ${GCP_PROJECT_ID}:${BQ_DATASET}

echo "BigQuery dataset '${BQ_DATASET}' created in location '${BQ_LOCATION}'"