import os
import logging
from utils import *

def main():
    PROCESSED_ZONE = os.getenv("PROCESSED_ZONE", "/data/processed/")
    ROLLING_PATH = os.getenv("ROLLING_PATH", "/data/features/rolling/")
    AGG_PATH = os.getenv("AGG_PATH", "/data/features/aggregated/")
    STAGE_NAME = os.getenv("STAGE_NAME", "Features")

    logging.info(f"Starting stage: {STAGE_NAME}")

    spark = create_spark_session(STAGE_NAME)
    try:
        # Read
        df = read_raw_parquet(spark, PROCESSED_ZONE)
    
        # Rolling averages
        df_rolling = get_rolling_avgs(df)
        save_parquet_file(df_rolling, ROLLING_PATH)

        # Aggregated metrics
        df_agg = get_aggregated_metrics(df)
        save_parquet_file(df_agg, AGG_PATH)
    except Exception as e:
        logging.error(f"Error in pipeline: {e}")
        raise
    finally:
        spark.stop()
 
if __name__ == "__main__":
    main()


