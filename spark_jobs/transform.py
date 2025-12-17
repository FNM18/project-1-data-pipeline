import os
import logging
from utils import *

def main():    
    RAW_ZONE = os.getenv("RAW_ZONE", "/data/raw_parquet/")
    PROCESSED_ZONE = os.getenv("PROCESSED_ZONE", "/data/processed/")
    STAGE_NAME = os.getenv("STAGE_NAME", "Transformation")

    logging.info(f"Starting stage: {STAGE_NAME}")
    
    spark = create_spark_session(STAGE_NAME)
    try:
        df = read_raw_parquet(spark, RAW_ZONE)
        df = fill_nulls(df)
        save_parquet_file(df, PROCESSED_ZONE)
    except Exception as e:
        logging.error(f"Error in pipeline: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()

