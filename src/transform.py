import os
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F, types as T
from src.quality import build_report

COLUMNS = ['trip_id', 'trip_start_timestamp', 'trip_end_timestamp', 'trip_seconds', 'trip_miles', 'pickup_community_area', 'fare', 'tips', 'trip_total']
SCHEMA = T.StructType([T.StructField(name, T.StringType(), True) for name in COLUMNS])


def clean_with_duplicates(raw):
    data = raw.select(
        F.trim('trip_id').alias('trip_id'),
        F.to_timestamp('trip_start_timestamp').alias('trip_start_timestamp'),
        F.to_timestamp('trip_end_timestamp').alias('trip_end_timestamp'),
        F.col('trip_seconds').cast('long').alias('trip_seconds'),
        F.col('trip_miles').cast('double').alias('trip_miles'),
        F.col('pickup_community_area').cast('int').alias('pickup_community_area'),
        F.col('fare').cast('decimal(12,2)').alias('fare'),
        F.col('tips').cast('decimal(12,2)').alias('tips'),
        F.col('trip_total').cast('decimal(12,2)').alias('trip_total'),
    )
    reason = (F.when(F.col('trip_id').isNull() | (F.col('trip_id') == ''), 'missing_trip_id')
              .when(F.col('trip_start_timestamp').isNull() | F.col('trip_end_timestamp').isNull() | (F.col('trip_end_timestamp') < F.col('trip_start_timestamp')), 'invalid_timestamp')
              .when(F.col('fare').isNull() | (F.col('fare') < 0), 'invalid_fare')
              .when(F.col('trip_total').isNull() | (F.col('trip_total') < 0), 'invalid_total')
              .when(F.col('trip_seconds').isNull() | (F.col('trip_seconds') < 0), 'invalid_duration')
              .when(F.col('trip_miles').isNotNull() & (F.col('trip_miles') < 0), 'invalid_distance')
              .when(F.col('tips').isNotNull() & (F.col('tips') < 0), 'invalid_tips'))
    checked = data.withColumn('rejection_reason', reason)
    rejected = checked.filter(F.col('rejection_reason').isNotNull())
    valid = checked.filter(F.col('rejection_reason').isNull()).drop('rejection_reason')
    ordering = F.sha2(F.to_json(F.struct(*[F.col(name) for name in COLUMNS]), {'ignoreNullFields': 'false'}), 256)
    window = Window.partitionBy('trip_id').orderBy(ordering)
    ranked = valid.withColumn('_row', F.row_number().over(window))
    duplicates = ranked.filter(F.col('_row') > 1).drop('_row')
    valid = ranked.filter(F.col('_row') == 1).drop('_row')
    return valid.withColumn('trip_date', F.to_date('trip_start_timestamp')), rejected, duplicates


def clean(raw):
    valid, rejected, _ = clean_with_duplicates(raw)
    return valid, rejected


def aggregates(valid):
    daily = valid.groupBy('trip_date').agg(F.count('*').alias('trip_count'), F.sum('trip_total').alias('revenue'))
    duration = valid.groupBy('trip_date').agg(F.avg('trip_seconds').alias('avg_duration_seconds'))
    zones = valid.filter(F.col('pickup_community_area').isNotNull()).groupBy('pickup_community_area').agg(F.count('*').alias('trip_count'), F.sum('trip_total').alias('revenue'))
    return daily, duration, zones.orderBy(F.desc('trip_count'), F.asc('pickup_community_area'))


def spark_session():
    return (SparkSession.builder.appName('chicago-taxi').master('local[2]')
            .config('spark.hadoop.fs.s3a.endpoint', os.getenv('S3_ENDPOINT', 'http://minio:9000'))
            .config('spark.hadoop.fs.s3a.access.key', os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin'))
            .config('spark.hadoop.fs.s3a.secret.key', os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin'))
            .config('spark.hadoop.fs.s3a.path.style.access', 'true')
            .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
            .config('spark.sql.session.timeZone', 'America/Chicago')
            .config('spark.sql.shuffle.partitions', '8').getOrCreate())


def main(stage):
    spark = spark_session()
    root = 's3a://' + os.getenv('S3_BUCKET', 'taxi-lake')
    start, end = os.getenv('START_DATE', '2023-01-01'), os.getenv('END_DATE', '2023-02-01')
    if stage == 'silver':
        raw = spark.read.schema(SCHEMA).option('header', True).csv(f'{root}/bronze/chicago_taxi/start={start}_end={end}/*.csv')
        valid, rejected, duplicates = clean_with_duplicates(raw)
        report = build_report(raw.count(), valid.count(), rejected.count(), duplicates.count(),
                              float(os.getenv('MAX_REJECTION_RATE', '0.05')))
        now = datetime.now(timezone.utc)
        report.update({'start_date': start, 'end_date_exclusive': end,
                       'run_id': os.getenv('AIRFLOW_CTX_DAG_RUN_ID') or now.strftime('manual_%Y%m%dT%H%M%S%fZ'),
                       'checked_at_utc': now.isoformat()})
        import boto3
        client = boto3.client('s3', endpoint_url=os.getenv('S3_ENDPOINT', 'http://minio:9000'),
                              aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin'),
                              aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin'),
                              region_name='us-east-1')
        body = json.dumps(report, indent=2).encode()
        bucket = os.getenv('S3_BUCKET', 'taxi-lake')
        client.put_object(Bucket=bucket, Key=f"quality/runs/{report['run_id']}.json", Body=body, ContentType='application/json')
        client.put_object(Bucket=bucket, Key='quality/latest.json', Body=body, ContentType='application/json')
        print('Reconciliation:', json.dumps(report))
        if not report['passed']:
            raise ValueError('Reconciliation or rejection-rate check failed; see quality report')
        valid.write.mode('overwrite').partitionBy('trip_date').parquet(f'{root}/silver/chicago_taxi')
        rejected.write.mode('overwrite').parquet(f'{root}/quarantine/chicago_taxi')
    elif stage == 'gold':
        valid = spark.read.parquet(f'{root}/silver/chicago_taxi')
        for name, frame in zip(('daily_revenue', 'average_trip_duration', 'pickup_zones'), aggregates(valid)):
            frame.write.mode('overwrite').parquet(f'{root}/gold/{name}')
    elif stage == 'quality':
        silver = spark.read.parquet(f'{root}/silver/chicago_taxi')
        daily = spark.read.parquet(f'{root}/gold/daily_revenue')
        count = silver.count()
        total = daily.agg(F.sum('trip_count')).first()[0]
        if count == 0 or count != total:
            raise ValueError(f'Quality check failed: silver={count}, gold={total}')
        print(f'Quality check passed: {count} trips')
    else:
        raise ValueError(f'Unknown stage: {stage}')
    spark.stop()


if __name__ == '__main__':
    import sys
    main(sys.argv[1])
