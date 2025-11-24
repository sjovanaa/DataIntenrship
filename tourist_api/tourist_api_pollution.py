import boto3
import pandas as pd
import json
import requests
from io import StringIO
import re
from datetime import datetime

# --- KONFIGURACIJA ---
BUCKET = "pollution-s3-bucket-jovana"
FOLDER = "pollution/"
OUTPUT_COL = "estimated_no_people"

# API konfiguracija (isti kao kod weather)
SECRET_NAME = "tourist_estimate_token"
REGION_NAME = "eu-west-1"
API_URL = "https://rq5fbome43vbdgq7xoe7d6wbwa0ngkgr.lambda-url.eu-west-1.on.aws/"

s3 = boto3.client("s3")

# --- Keširanje ---
_cached_token = None
_date_cache = {}  # keš API poziva po datumu


# --- Funkcija get_secret() je ista kao u weather skripti ---
# importuj je iz weather skripte ili definiši ovde ako ne koristiš module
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


# --- API poziv po datumu sa keširanjem ---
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


# --- Vrati estimate za Beograd ---
def get_estimate_for_date(date_str):
    data = fetch_city_estimates(date_str)
    df = pd.DataFrame(data.get("info", []))
    beograd_row = df[df['name'].str.lower() == 'belgrade']
    if not beograd_row.empty:
        return int(beograd_row['estimated_no_people'].iloc[0])
    return 0


# --- Obrada jednog CSV fajla ---
def enrich_file_s3(key):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    body = obj['Body'].read()

    # Čitanje CSV-a (delimitator može biti ; ili , ili tab)
    df = pd.read_csv(StringIO(body.decode('utf-8-sig')), sep=None, engine='python', dtype=str)
    df.columns = df.columns.str.strip()

    if 'time_date' not in df.columns:
        print(f"Skipping file, missing 'time_date' column: {key}")
        return

    # Parsiranje datuma iz prvog reda
    first_date_str = df['time_date'].iloc[0].strip()
    try:
        date_obj = datetime.strptime(first_date_str, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        # fallback ako je neki drugi format
        try:
            date_obj = datetime.strptime(first_date_str, "%m/%d/%Y %H:%M")
        except ValueError:
            print(f"Cannot parse date {first_date_str} in file {key}")
            return

    date_str = date_obj.date().isoformat()
    df.loc[:, OUTPUT_COL] = get_estimate_for_date(date_str)

    # Sačuvaj nazad u S3
    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False, sep='\t', encoding='utf-8-sig')
    s3.put_object(Bucket=BUCKET, Key=key, Body=csv_buffer.getvalue())
    print(f"Enriched file saved: {key} with date {date_str}")


# --- Obrada svih fajlova u bucketu ---
def enrich_pollution():
    paginator = s3.get_paginator('list_objects_v2')
    partition_pattern = re.compile(r'partition_date=(\d{4}-\d{2}-\d{2})/')
    for page in paginator.paginate(Bucket=BUCKET, Prefix=FOLDER):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if partition_pattern.search(key) and key.endswith(".csv"):
                enrich_file_s3(key)


# --- Glavni deo ---
if __name__ == "__main__":
    print("Starting enrichment for pollution files (all dates)...")
    enrich_pollution()
    print("All pollution files processed.")
