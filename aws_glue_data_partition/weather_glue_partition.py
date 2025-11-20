import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_date, lit
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

SOURCE_PATH = "s3://jovana-s3-bucket-v1/weather/Beograd"


TARGET_PATH = "s3://weather-s3-bucket-jovana/weather"

print(f"Reading data from {SOURCE_PATH}...")

df = spark.read.option("header", True) \
               .option("recursiveFileLookup", "true") \
               .csv(SOURCE_PATH)

print(f"Total rows read: {df.count()}")
print(f"Columns: {df.columns}")

required_cols = ["name", "time_date", "weather_temperature", "weather_windSpeed"]
missing_cols = [c for c in required_cols if c not in df.columns]
if missing_cols:
    raise Exception(f"Missing required columns: {missing_cols}")

# --- Clean data: remove rows with nulls in key columns ---
df = df.dropna(subset=required_cols)
print(f"Rows after dropping nulls: {df.count()}")

df = df.withColumn("partition_date", to_date(col("time_date")))

df = df.withColumnRenamed("weather_temperature", "temperature") \
       .withColumnRenamed("weather_windSpeed", "wind_speed")

df = df.select("name", "time_date", "temperature", "wind_speed", "partition_date")

print(f"Writing partitioned data to {TARGET_PATH} ...")
df.write.mode("overwrite") \
    .partitionBy("partition_date") \
    .option("header", True) \
    .option("sep", ";") \
    .csv(TARGET_PATH)

print("Data successfully written to S3.")
print("Example partitions created:")
spark.read.option("header", True).csv(TARGET_PATH).select("partition_date").distinct().show(5)
