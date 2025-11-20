import os
import sys
import shutil
import subprocess
import boto3
import re
import glob
import traceback

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, round as spark_round, lit

JAVA_HOME = r'C:\Program Files\Java\jdk-17'
HADOOP_HOME = r'C:\hadoop'
VENV_PY = r'C:\Users\Lenovo\weather_script\.venv\Scripts\python.exe'

os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["PYSPARK_PYTHON"] = VENV_PY
os.environ["PYSPARK_DRIVER_PYTHON"] = VENV_PY

bins = [os.path.join(JAVA_HOME, "bin"), os.path.join(HADOOP_HOME, "bin")]
os.environ["PATH"] = os.pathsep.join(bins + [os.environ.get("PATH", "")])


def abort(msg):
    print("ERROR:", msg)
    sys.exit(1)


java_exe = os.path.join(JAVA_HOME, "bin", "java.exe")
if not (os.path.isfile(java_exe) or shutil.which("java")):
    abort(f"`java.exe` not found at `{java_exe}` and no `java` on PATH. Install JDK and set `JAVA_HOME`.")

print("JAVA_HOME ->", JAVA_HOME)
print("HADOOP_HOME ->", HADOOP_HOME)
print("PYSPARK_PYTHON ->", VENV_PY)
print("PATH contains java?:", bool(shutil.which("java")))

try:
    proc = subprocess.run([shutil.which("java") or java_exe, "-version"], capture_output=True, text=True)
    print("java -version:", (proc.stderr or proc.stdout).splitlines()[0] if (proc.stderr or proc.stdout) else "unknown")
except Exception as e:
    print("Warning: unable to execute `java -version`:", e)

print("Environment checks done — now importing PySpark.")

BUCKET_NAME = "jovana-s3-bucket-v1"
TARGET_FOLDER = "weather/Beograd/03-05-2022/"
LOCAL_DOWNLOAD_FOLDER = "downloaded_weather_files"
os.makedirs(LOCAL_DOWNLOAD_FOLDER, exist_ok=True)

s3 = boto3.client("s3", region_name="eu-west-1")

print("Listing all files in bucket to check paths...")
paginator = s3.get_paginator('list_objects_v2')
all_files = []
for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=TARGET_FOLDER):
    for obj in page.get('Contents', []):
        key = obj.get('Key')
        if key:
            all_files.append(key)
            print(key)

if not all_files:
    abort(f"No files found in `{TARGET_FOLDER}`")

downloaded_files = []
for key in all_files:
    local_path = os.path.join(LOCAL_DOWNLOAD_FOLDER, os.path.basename(key))
    try:
        print(f"Downloading `{key}` -> `{local_path}`")
        s3.download_file(BUCKET_NAME, key, local_path)
        downloaded_files.append(local_path)
    except Exception as e:
        print(f"Failed to download `{key}`:", e)

if not downloaded_files:
    abort("No files downloaded.")

try:
    spark = SparkSession.builder.appName("WeatherDataProcessing").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
except Exception as e:
    traceback.print_exc()
    abort("Unable to start SparkSession. Check JAVA_HOME, HADOOP_HOME, and PATH.")

df_list = []
for f in downloaded_files:
    match = re.search(r'(\d{4}-\d{2}-\d{2})', os.path.basename(f))
    date_from_file = match.group(1) if match else None
    try:
        df = spark.read.option("header", True).csv(f)

        if "time_date" in df.columns:
            df = df.withColumnRenamed("time_date", "datetime")

        if date_from_file:
            df = df.withColumn("date_from_filename", lit(date_from_file))

        df_list.append(df)
    except Exception as e:
        print(f"Failed to read `{f}` with Spark:", e)

if not df_list:
    abort("No dataframes loaded.")

df_all = df_list[0]
for df in df_list[1:]:
    df_all = df_all.unionByName(df, allowMissingColumns=True)

df_processed = df_all.withColumn("datetime_iso", to_timestamp(col("datetime"))) \
    .withColumn("temperature", col("weather_temperature").cast("double")) \
    .withColumn("wind_speed_kmh", spark_round(col("weather_windSpeed").cast("double") * 3.6, 2)) \
    .select("name", "datetime_iso", "temperature", "wind_speed_kmh", "date_from_filename")

OUTPUT_FILE = os.path.join("weather_processed", "weather_dorcol.csv")
OUTPUT_DIR = os.path.dirname(OUTPUT_FILE)
os.makedirs(OUTPUT_DIR, exist_ok=True)

tmp_out_dir = os.path.join(OUTPUT_DIR, "_tmp_out")
if os.path.isdir(tmp_out_dir):
    shutil.rmtree(tmp_out_dir)

df_processed.coalesce(1).write.option("header", True).option("sep", ";").mode("overwrite").csv(tmp_out_dir)

part_files = glob.glob(os.path.join(tmp_out_dir, "part-*"))
if part_files:
    shutil.move(part_files[0], OUTPUT_FILE)
    print(f"Processed CSV saved to `{OUTPUT_FILE}`")
    shutil.rmtree(tmp_out_dir)
else:
    print("No part file produced, check Spark write output.")

spark.stop()
