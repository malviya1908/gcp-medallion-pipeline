import os
import sys
import traceback
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, sum, avg, countDistinct, current_timestamp

from utils.config_loader import load_env, load_config, get_pipeline_paths
from utils.logger import get_logger
from utils.email_notifier import send_email


def run(spark: SparkSession, config: dict, paths: dict, project_id: str, bucket_name: str, run_date: str):

    logger = get_logger("silver_to_gold")

    logger.info("=" * 60)
    logger.info("STAGE: Silver → Gold started")
    logger.info("=" * 60)

    try:
        # Read Silver
        df_silver = spark.read.parquet(paths["silver_path"])
        silver_count = df_silver.count()
        logger.info(f"Silver records read for Gold: {silver_count}")

        # Aggregate
        df_gold = df_silver.groupBy("order_date", "category", "region") \
            .agg(
                round(sum("total_price"), 2).alias("total_revenue"),
                countDistinct("order_id").alias("total_orders"),
                sum("quantity").alias("total_quantity"),
                round(avg("unit_price"), 2).alias("avg_unit_price"),
            ) \
            .withColumn("ingestion_timestamp", current_timestamp())

        gold_count = df_gold.count()
        logger.info(f"Gold aggregated records: {gold_count}")

        # Data quality checks
        logger.info("Running Gold data quality checks...")

        if gold_count == 0:
            raise ValueError("DQ Failed: Gold dataframe is empty")

        # Check required columns exist in schema
        required_columns = config['data_quality']['gold']['required_columns']
        missing_columns  = [c for c in required_columns if c not in df_gold.columns]
        if missing_columns:
            raise ValueError(f"DQ Failed: missing columns in Gold: {missing_columns}")
        logger.info("DQ passed: all required columns present")

        total_revenue_sum = df_gold.agg(sum("total_revenue")).collect()[0][0]
        if total_revenue_sum <= 0:
            raise ValueError(f"DQ Failed: total_revenue sum is {total_revenue_sum}")
        logger.info(f"DQ passed: total_revenue sum = {total_revenue_sum}")

        expected_categories = {"Electronics", "Clothing", "Grocery", "Furniture", "Sports"}
        actual_categories   = {row['category'] for row in df_gold.select("category").distinct().collect()}
        missing             = expected_categories - actual_categories
        if missing:
            logger.warning(f"DQ Warning: missing categories in Gold: {missing}")
        else:
            logger.info("DQ passed: all expected categories present")

        logger.info("All Gold DQ checks passed")

        # Write Gold
        df_gold.write \
            .mode("overwrite") \
            .parquet(paths["gold_path"])

        logger.info(f"Gold written to: {paths['gold_path']}")

        # Reset before BQ write - BQ connector doesn't support dynamic overwrite mode
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")

        # Load to BigQuery
        df_gold.write \
            .format("bigquery") \
            .option("table", f"{project_id}.{paths['bq_dataset']}.{paths['bq_table']}") \
            .option("temporaryGcsBucket", bucket_name) \
            .mode("overwrite") \
            .save()

        logger.info(f"Gold loaded to BigQuery: {project_id}.{paths['bq_dataset']}.{paths['bq_table']}")
        logger.info("STAGE: Silver → Gold completed successfully")

        # Send mail
        send_email(
            stage="Gold",
            status="SUCCESS",
            run_date=run_date,
            project_id=project_id,
            bucket_name=bucket_name,
            details=f"Silver records read  : {silver_count}\nGold records written : {gold_count}\nTotal revenue        : {total_revenue_sum}\nBigQuery table       : {project_id}.{paths['bq_dataset']}.{paths['bq_table']}"
        )

    except Exception as e:
        logger.error("STAGE: Silver → Gold FAILED")
        logger.error(traceback.format_exc())
        send_email(
            stage="Gold",
            status="FAILED",
            run_date=run_date,
            project_id=project_id,
            bucket_name=bucket_name,
            details=traceback.format_exc()
        )
        raise


if __name__ == "__main__":

    bucket_name = sys.argv[1]
    load_env(bucket_name)

    project_id  = os.environ["GCP_PROJECT_ID"]
    run_date    = datetime.today().strftime("%Y-%m-%d")

    config = load_config(bucket_name)
    paths  = get_pipeline_paths(config, bucket_name, run_date)

    spark = SparkSession.builder \
        .appName(f"silver_to_gold_{run_date}") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()

    spark.conf.set("parentProject", project_id)

    try:
        run(spark, config, paths, project_id, bucket_name, run_date)
    finally:
        spark.stop()