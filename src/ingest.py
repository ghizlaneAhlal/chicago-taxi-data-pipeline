import csv
import hashlib
import io
import json
import os
from datetime import date, datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = 'https://data.cityofchicago.org/resource/wrvz-psew.csv'


def fetch_pages(start, end, page_size, get):
    if date.fromisoformat(start) >= date.fromisoformat(end) or page_size < 1:
        raise ValueError('Invalid date range or page size')
    offset = 0
    while True:
        params = {'$select': 'trip_id,trip_start_timestamp,trip_end_timestamp,trip_seconds,trip_miles,pickup_community_area,fare,tips,trip_total', '$where': f"trip_start_timestamp >= '{start}T00:00:00' AND trip_start_timestamp < '{end}T00:00:00'", '$order': 'trip_start_timestamp, trip_id', '$limit': page_size, '$offset': offset}
        data = get(params)
        rows = sum(1 for _ in csv.reader(io.StringIO(data.decode('utf-8-sig')))) - 1
        if rows <= 0:
            if offset == 0:
                raise ValueError('No trips returned for the requested period')
            return
        yield data
        if rows < page_size:
            return
        offset += rows


def download(params):
    headers = {'User-Agent': 'chicago-taxi-pipeline/1.0'}
    if os.getenv('SOCRATA_APP_TOKEN'):
        headers['X-App-Token'] = os.environ['SOCRATA_APP_TOKEN']
    with urlopen(Request(API + '?' + urlencode(params), headers=headers), timeout=120) as response:
        return response.read()


def main():
    import boto3
    start = os.getenv('START_DATE', '2023-01-01')
    end = os.getenv('END_DATE', '2023-02-01')
    page_size = int(os.getenv('PAGE_SIZE', '50000'))
    bucket = os.getenv('S3_BUCKET', 'taxi-lake')
    client = boto3.client('s3', endpoint_url=os.getenv('S3_ENDPOINT', 'http://minio:9000'), aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin'), aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin'), region_name='us-east-1')
    existing = [item['Name'] for item in client.list_buckets()['Buckets']]
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)
    prefix = f'bronze/chicago_taxi/start={start}_end={end}/'
    paginator = client.get_paginator('list_objects_v2')
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{'Key': item['Key']} for item in page.get('Contents', [])]
        if objects:
            client.delete_objects(Bucket=bucket, Delete={'Objects': objects})
    files = []
    for index, data in enumerate(fetch_pages(start, end, page_size, download)):
        key = f'{prefix}page-{index:05d}.csv'
        client.put_object(Bucket=bucket, Key=key, Body=data, ContentType='text/csv')
        files.append({'key': key, 'sha256': hashlib.sha256(data).hexdigest()})
    metadata = {'source': API, 'start_inclusive': start, 'end_exclusive': end, 'page_size': page_size, 'ingested_at_utc': datetime.now(timezone.utc).isoformat(), 'files': files}
    client.put_object(Bucket=bucket, Key=f'metadata/start={start}_end={end}.json', Body=json.dumps(metadata, indent=2).encode())
    print(f'Ingested {len(files)} pages for {start} to {end}')


if __name__ == '__main__':
    main()
