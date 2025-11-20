import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_timestamp, to_date

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

SOURCE_PATH = "s3://jovana-s3-bucket-v1/pollution/Beograd"
TARGET_PATH = "s3://sensor-s3-bucket-jovana/sensor"

print(f"Reading data from: {SOURCE_PATH}")

df = spark.read.option("header", True) \
               .option("recursiveFileLookup", "true") \
               .csv(SOURCE_PATH)

print(f"Total rows read: {df.count()}")
print(f"Columns: {df.columns}")

required_cols = [
    "time_nano",
    "location_latitude",
    "location_longitude",
    "location_name",
    "name",
    "pms7003Measurement_pm10Atmo",
    "pms7003Measurement_pm25Atmo",
    "pms7003Measurement_pm100Atmo",
    "bmp280Measurement_temperature",
    "bmp280Measurement_pressure",
    "dht11Measurement_humidity"
]

missing = [c for c in required_cols if c not in df.columns]
if missing:
    raise Exception(f"Missing required columns: {missing}")

df = df.withColumn("timestamp", (col("time_nano") / 1_000_000_000).cast("double"))
df = df.withColumn("datetime", to_timestamp(col("timestamp")))

df = df.withColumn("date", to_date(col("datetime")))

df = df.select(*required_cols, "datetime", "date")

print("Preview:")
df.show(5)

print(f"Writing partitioned data to {TARGET_PATH}")

df.write.mode("overwrite") \
    .partitionBy("date") \
    .option("header", True) \
    .csv(TARGET_PATH)


