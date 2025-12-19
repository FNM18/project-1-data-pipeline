import os
import logging
from utils import *

def main():
    PROCESSED_ZONE = os.getenv("PROCESSED_ZONE", "/data/processed/")
    ROLLING_PATH = os.getenv("ROLLING_PATH", "/data/features/rolling/")
    AGG_PATH = os.getenv("AGG_PATH", "/data/features/aggregated/")
    STAGE_NAME = os.getenv("STAGE_NAME", "Features")

    # AWS credentials for S3 (passed from pipeline.py)
    AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
    AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
    S3_BUCKET_PATH = os.getenv("S3_BUCKET_PATH", "s3a://my-company-data-pipeline/processed/")
    PARTITION_COL = os.getenv("PARTITION_COL", "date") 

    logging.info(f"Starting stage: {STAGE_NAME}")

    spark = create_spark_session(STAGE_NAME, s3=True)
    try:
        # -------------------- Read processed data --------------------
        df = read_raw_parquet(spark, PROCESSED_ZONE)
    
        # -------------------- Rolling averages --------------------
        df_rolling = get_rolling_avgs(df)
        save_parquet_file(df_rolling, ROLLING_PATH)

        # -------------------- Aggregated metrics --------------------
        df_agg = get_aggregated_metrics(df)
        save_parquet_file(df_agg, AGG_PATH)

        # -------------------- Step 5: Write to S3 --------------------
        if AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
            logging.info("Writing final aggregated data to S3...")
            # Configure Spark S3 access
            hadoop_conf = spark._jsc.hadoopConfiguration()
            hadoop_conf.set("fs.s3a.access.key", AWS_ACCESS_KEY_ID)
            hadoop_conf.set("fs.s3a.secret.key", AWS_SECRET_ACCESS_KEY)
            hadoop_conf.set("fs.s3a.endpoint", "s3.amazonaws.com")

            df_agg.write \
                .mode("overwrite") \
                .partitionBy(PARTITION_COL) \
                .parquet(S3_BUCKET_PATH)
            logging.info("Data successfully written to S3.")
        else:
            logging.warning("AWS credentials not found; skipping S3 write.")

    except Exception as e:
        logging.error(f"Error in pipeline: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
