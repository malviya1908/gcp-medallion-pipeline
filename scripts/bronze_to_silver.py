import os
import sys
import traceback
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_date, round, current_timestamp, lit

from utils.config_loader import load_env, load_config, get_pipeline_paths
from utils.logger import get_logger
from utils.email_notifier import send_email


def run(spark: SparkSession, config: dict, paths: dict, project_id: str, bucket_name: str, run_date: str):

    logger = get_logger("bronze_to_silver")

    logger.info("=" * 60)
    logger.info("STAGE: Bronze → Silver started")
    logger.info("=" * 60)

    try:
        bronze_schema = StructType([
            StructField("order_id",     StringType(), True),
            StructField("customer_id",  StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("category",     StringType(), True),
            StructField("quantity",     DoubleType(), True),
            StructField("unit_price",   DoubleType(), True),
            StructField("order_date",   StringType(), True),
            StructField("region",       StringType(), True),
        ])

        # Read bronze data
        df_bronze = spark.read \
            .option("header", "true") \
            .schema(bronze_schema) \
            .csv(paths["bronze_path"])

        bronze_count = df_bronze.count()
        logger.info(f"Bronze records read: {bronze_count}")

        # Clean
        df_silver = df_bronze \
            .dropDuplicates(["order_id"]) \
            .filter(col("quantity").isNotNull() & (col("quantity") > 0)) \
            .filter(col("unit_price").isNotNull() & (col("unit_price") > 0)) \
            .filter(col("order_id").isNotNull()) \
            .filter(col("order_date").isNotNull()) \
            .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd")) \
            .withColumn("total_price", round(col("quantity") * col("unit_price"), 2)) \
            .withColumn("ingestion_timestamp", current_timestamp()) \
            .withColumn("source_file", lit(paths["bronze_path"]))

        silver_count = df_silver.count()
        logger.info(f"Silver records after cleaning: {silver_count}")
        logger.info(f"Rows dropped: {bronze_count - silver_count}")

        # Data quality checks
        logger.info("Running Silver data quality checks...")

        # Check required columns exist in schema
        required_columns = config['data_quality']['silver']['required_columns']
        missing_columns  = [c for c in required_columns if c not in df_silver.columns]
        if missing_columns:
            raise ValueError(f"DQ Failed: missing columns in Silver: {missing_columns}")
        logger.info("DQ passed: all required columns present")

        for column in config['data_quality']['silver']['not_null_columns']:
            null_count = df_silver.filter(col(column).isNull()).count()
            if null_count > 0:
                raise ValueError(f"DQ Failed: column '{column}' has {null_count} null values")
            logger.info(f"DQ passed: {column} has 0 nulls")

        if silver_count == 0:
            raise ValueError("DQ Failed: Silver dataframe is empty")

        logger.info("All Silver DQ checks passed")

        # Write Silver
        df_silver.write \
            .mode("overwrite") \
            .parquet(paths["silver_path"])

        logger.info(f"Silver written to: {paths['silver_path']}")
        logger.info("STAGE: Bronze → Silver completed successfully")

        # Send email
        send_email(
            stage="Silver",
            status="SUCCESS",
            run_date=run_date,
            project_id=project_id,
            bucket_name=bucket_name,
            details=f"Bronze records read  : {bronze_count}\nSilver records written: {silver_count}\nRows dropped          : {bronze_count - silver_count}"
        )

    except Exception as e:
        logger.error("STAGE: Bronze → Silver FAILED")
        logger.error(traceback.format_exc())
        send_email(
            stage="Silver",
            status="FAILED",
            run_date=run_date,
            project_id=project_id,
            bucket_name=bucket_name,
            details=traceback.format_exc()
        )
        raise


if __name__ == "__main__":

    # Bootstrap: bucket name passed as arg so we can pull .env from GCS
    bucket_name = sys.argv[1]
    load_env(bucket_name)

    project_id  = os.environ["GCP_PROJECT_ID"]
    run_date    = datetime.today().strftime("%Y-%m-%d")

    config = load_config(bucket_name)
    paths  = get_pipeline_paths(config, bucket_name, run_date)

    spark = SparkSession.builder \
        .appName(f"bronze_to_silver_{run_date}") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()

    spark.conf.set("parentProject", project_id)

    try:
        run(spark, config, paths, project_id, bucket_name, run_date)
    finally:
        spark.stop()