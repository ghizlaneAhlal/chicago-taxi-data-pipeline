def load_parts(client, bucket, prefix, decode):
    paginator = client.get_paginator('list_objects_v2')
    keys = sorted(item['Key'] for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
                  for item in page.get('Contents', []) if item['Key'].endswith('.parquet'))
    if not keys:
        raise ValueError(f'No Parquet data found in {prefix}; run the pipeline first.')
    return [decode(client.get_object(Bucket=bucket, Key=key)['Body'].read()) for key in keys]


def quality_summary(valid, rejection_counts):
    rejected = sum(rejection_counts.values())
    return {'valid': valid, 'rejected': rejected, 'total': valid + rejected}
