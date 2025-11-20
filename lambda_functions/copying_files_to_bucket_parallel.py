import os
import boto3
from concurrent.futures import ThreadPoolExecutor

s3 = boto3.client("s3")

def copy_file(source_bucket, destination_bucket, source_prefix, destination_prefix, key):
    dest_key = key.replace(source_prefix, destination_prefix)
    s3.copy_object(
        Bucket=destination_bucket,
        CopySource={"Bucket": source_bucket, "Key": key},
        Key=dest_key
    )
    print(f"Copied {key} to {dest_key}")
    return 1

def lambda_handler(event, context):
    source_bucket = os.environ["SOURCE_BUCKET"]
    destination_bucket = os.environ["DEST_BUCKET"]
    folder_name = os.environ["FOLDER_NAME"]
    city = os.environ["CITY"]

    source_prefix = f"{folder_name}/{city}/"
    destination_prefix = f"{folder_name}/{city}/"

    paginator = s3.get_paginator('list_objects_v2')
    page_iterator = paginator.paginate(Bucket=source_bucket, Prefix=source_prefix)

    all_keys = []
    for page in page_iterator:
        if "Contents" in page:
            for obj in page["Contents"]:
                all_keys.append(obj["Key"])

    files_copied = 0
    with ThreadPoolExecutor(max_workers=10) as executor:
        results = executor.map(
            lambda key: copy_file(source_bucket, destination_bucket, source_prefix, destination_prefix, key),
            all_keys
        )
        files_copied = sum(results)

    return {
        "status": "success",
        "files_copied": files_copied
    }
#usled paginacije u slucaju velikog broja fajlova  nije bilo moguce da se prebace svi fajlovi u sensor
# folderu jer ih je bilo najvise pre isteka timeouta zato je potrebno kopirati vise odjednom