import os
import logging
from utils import *

def main():
    RAW_PATH = os.getenv("RAW_PATH", "/data/raw_csv/sensors.csv")
    RAW_ZONE = os.getenv("RAW_ZONE", "/data/raw_parquet/")
    STAGE_NAME = os.getenv("STAGE_NAME", "Ingestion")

    logging.info(f"Starting stage: {STAGE_NAME}")
    
    spark = create_spark_session(STAGE_NAME)
    
    try:
        df = read_raw_csv(spark, RAW_PATH)
        logging.info(f"Schema: {df.schema}")
        save_parquet_file(df, RAW_ZONE)
    except Exception as e:
            logging.error(f"Ingest failed: {e}")
            raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()




