import os
import sys

from src.transform import spark_session


def main():
    spark = spark_session()
    root = 's3a://' + os.getenv('S3_BUCKET', 'taxi-lake')
    for table in ('daily_revenue', 'average_trip_duration', 'pickup_zones'):
        spark.read.parquet(f'{root}/gold/{table}').createOrReplaceTempView(table)
    spark.sql(sys.argv[1]).show(100, truncate=False)
    spark.stop()


if __name__ == '__main__':
    main()
