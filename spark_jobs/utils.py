from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType
from pyspark.sql.functions import col, avg , sum, min, max, count, when
from pyspark.sql.window import Window

import logging,os, shutil
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


# ------------------ Spark Session ------------------
def create_spark_session(stage_name: str, s3: bool = False) -> SparkSession:
    """
    Create and return a SparkSession with the given app name.
    """
    builder = SparkSession.builder.appName(stage_name)
    
    if s3:
        # Get keys from environment
        access_key = os.getenv("AWS_ACCESS_KEY_ID")
        secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
        
        builder = builder \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.access.key", access_key) \
            .config("spark.hadoop.fs.s3a.secret.key", secret_key) \
            .config("spark.hadoop.fs.s3a.endpoint", "s3.amazonaws.com")
            
    return builder.getOrCreate()

# ------------------ Data Reading ------------------
def read_raw_csv(spark: SparkSession, path: str) -> DataFrame:
    """
    Read raw CSV data into a DataFrame with an explicit schema.
    """
    schema = StructType([
        StructField("date", DateType(), True),
        StructField("device", StringType(), True),
        StructField("failure", IntegerType(), True),
        *[StructField(f"metric{i}", IntegerType(), True) for i in range(1, 10)]
    ])
    logging.info(f"Reading raw data from: {path}")
    df = spark.read.csv(path, schema=schema, dateFormat="M/d/yyyy", header=True)
    return df

def read_raw_parquet(spark: SparkSession, path: str) -> DataFrame:
    """Read raw Parquet data."""
    df = spark.read.parquet(path)
    return df


# ------------------ Save Parquet ------------------
def save_parquet_file(df: DataFrame, path: str) -> None:
    """
    Save the DataFrame to a Parquet file, overwriting if exists.
    """
    logging.info(f"Writing DataFrame to Parquet at: {path}")
    
    # Fail-safe: Manually clear the directory if it's a local path
    if path.startswith("/data"):
        local_path = path
        if os.path.exists(local_path):
            try:
                logging.info(f"Manually removing existing directory to avoid lock errors: {local_path}")
                shutil.rmtree(local_path)
            except Exception as e:
                logging.warning(f"Could not manually remove {local_path}: {e}")

    logging.info(f"Writing DataFrame...")
    df.write.parquet(path, mode="overwrite")


# ------------------ Null Check & Handling ------------------
def fill_nulls(df: DataFrame) -> DataFrame:
    """
    Check for nulls in all columns and fill them with defaults if necessary.
    Returns a DataFrame with nulls handled.
    """
    logging.info("Checking for null values...")
    df.select(
        [sum(
            when(
                col(column).isNull(), 
                1).otherwise(0)
            ).alias(column) for column in df.columns]
        ).show()
    # Fill nulls with defaults
    fill_dict = {
        "failure": 0,
        **{f"metric{i}": 0 for i in range(1, 10)}
    }
    df = df.fillna(fill_dict)
    return df



# ------------------ Rolling Averages ------------------
def get_rolling_avgs(df: DataFrame) -> DataFrame:
    """
    Compute rolling averages for metric1-9 per device over a 3-row window ordered by date.
    """
    logging.info("Calculating rolling averages...")
    window_spec = Window.partitionBy("device").orderBy("date").rowsBetween(-2, 0)
    df_rolling = df
    for i in range(1, 10):
        df_rolling = df_rolling.withColumn(f"metric{i}_rolling_avg", avg(col(f"metric{i}")).over(window_spec))
    return df_rolling

# ------------------ Aggregated Metrics ------------------
def get_aggregated_metrics(df: DataFrame) -> DataFrame:
    """
    Compute per-device aggregates: avg, min, max, total failures, number of records.
    """
    logging.info("Calculating aggregated metrics...")
    avg_list = [avg(f"metric{i}").alias(f"avg_metric{i}") for i in range(1, 10)]
    min_list = [min(f"metric{i}").alias(f"min_metric{i}") for i in range(1, 10)]
    max_list = [max(f"metric{i}").alias(f"max_metric{i}") for i in range(1, 10)]
    
    df_agg = df.groupBy("device", "date").agg(
        *avg_list,
        sum("failure").alias("total_failures"),
        *min_list,
        *max_list,
        count("*").alias("num_records")
    )
    return df_agg


