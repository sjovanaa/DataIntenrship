import os
import json
import boto3
from datetime import datetime

dynamodb = boto3.resource('dynamodb')
table_name = os.environ['DYNAMO_TABLE']
table = dynamodb.Table(table_name)

WATCHED_PREFIXES = ['pollution/', 'sensor/', 'weather/']

def lambda_handler(event, context):
    for record in event.get('Records', []):
        try:
            body = json.loads(record['body'])

            s3_info = body['Records'][0]['s3']
            bucket = s3_info['bucket']['name']
            key = s3_info['object']['key']

            if not any(key.startswith(prefix) for prefix in WATCHED_PREFIXES):
                print(f"Skipping {key}")
                continue

            table.put_item(
                Item={
                    'file_name': key,
                    'timestamp': datetime.utcnow().isoformat(),
                    'status': 0
                }
            )
            print(f"Processed {key} successfully")

        except Exception as e:
            print(f"Error processing record: {e}")
            raise e
