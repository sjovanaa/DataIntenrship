import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_date

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

SOURCE_PATH = "s3://jovana-s3-bucket-v1/pollution/Beograd-pollution/"
TARGET_PATH = "s3://pollution-s3-bucket-jovana/pollution"

print(f"Reading data from {SOURCE_PATH}...")

df = spark.read.option("header", True) \
               .option("recursiveFileLookup", "true") \
               .csv(SOURCE_PATH)

print(f"Total rows read: {df.count()}")
print(f"Columns: {df.columns}")

required_cols = [
    "name",
    "time_nano",
    "time_date",
    "location_latitude",
    "location_longitude",
    "location_name",
    "measurement_pm10Atmo",
    "measurement_pm25Atmo",
    "measurement_pm100Atmo"
]

missing_cols = [c for c in required_cols if c not in df.columns]
if missing_cols:
    raise Exception(f"Missing required columns: {missing_cols}")

df = df.withColumn("partition_date", to_date(col("time_date")))

df = df.select(*required_cols, "partition_date")

print(f"Writing partitioned data to {TARGET_PATH}...")

df.write.mode("overwrite") \
    .partitionBy("partition_date") \
    .option("header", True) \
    .csv(TARGET_PATH)
