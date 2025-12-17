from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField,IntegerType, StringType, DoubleType, TimestampType, DateType
from pyspark.sql.functions import col, sum, when

def main():
    spark = SparkSession.builder.appName("Test").getOrCreate()
    df2 = spark.read.parquet("/data/processed/sensors.parquet")
    df2.printSchema()


    df2.show()

    spark.stop()

if __name__ == "__main__":
    main()


