import boto3
import pandas as pd
import json
import requests
from io import StringIO
import re

BUCKET = "weather-s3-bucket-jovana"
FOLDER = "weather/"
OUTPUT_COL = "estimated_no_people"

SECRET_NAME = "tourist_estimate_token"
REGION_NAME = "eu-west-1"
API_URL = "https://rq5fbome43vbdgq7xoe7d6wbwa0ngkgr.lambda-url.eu-west-1.on.aws/"

s3 = boto3.client("s3")
_cached_token = None
_date_cache = {}  # keš API poziva po datumu


def get_secret(secret_name=SECRET_NAME, region_name=REGION_NAME):
    global _cached_token
    if _cached_token:
        return _cached_token
    client = boto3.client("secretsmanager", region_name=region_name)
    resp = client.get_secret_value(SecretId=secret_name)
    raw = resp.get("SecretString", "")
    try:
        parsed = json.loads(raw)
        token = parsed.get("token") or list(parsed.values())[0]
    except json.JSONDecodeError:
        token = raw.strip()
    _cached_token = token
    return token


def fetch_city_estimates(date_str):
    if date_str in _date_cache:
        return _date_cache[date_str]
    token = get_secret()
    headers = {"Authorization": f"Bearer {token}"}
    params = {"date": date_str}
    r = requests.get(API_URL, headers=headers, params=params, timeout=20)
    r.raise_for_status()
    data = r.json()
    _date_cache[date_str] = data
    return data


def get_estimate_for_date(date_str):
    data = fetch_city_estimates(date_str)
    df = pd.DataFrame(data.get("info", []))
    beograd_row = df[df['name'].str.lower() == 'belgrade']
    if not beograd_row.empty:
        return int(beograd_row['estimated_no_people'].iloc[0])
    return 0


def enrich_file_s3(key, date_str):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    df = pd.read_csv(obj['Body'], sep=';', dtype=str)

    if df.empty:
        print(f"Skipping empty file: {key}")
        return

    df[OUTPUT_COL] = get_estimate_for_date(date_str)

    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False, sep=';')
    s3.put_object(Bucket=BUCKET, Key=key, Body=csv_buffer.getvalue())
    print(f"Enriched file saved: {key} with date {date_str}")


def enrich_weather():
    paginator = s3.get_paginator('list_objects_v2')
    partition_pattern = re.compile(r'partition_date=(\d{4}-\d{2}-\d{2})/')
    for page in paginator.paginate(Bucket=BUCKET, Prefix=FOLDER):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            match = partition_pattern.search(key)
            if match and key.endswith(".csv"):
                date_str = match.group(1)
                enrich_file_s3(key, date_str)


if __name__ == "__main__":
    print("Starting enrichment for weather files (all dates)...")
    enrich_weather()
    print("All weather files processed.")
