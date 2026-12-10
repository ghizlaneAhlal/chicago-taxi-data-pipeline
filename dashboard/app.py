import io
import json
import os

import boto3
from botocore.exceptions import ClientError
import pandas as pd
import pyarrow.parquet as parquet
import streamlit as st

from data import load_parts, quality_summary

st.set_page_config(page_title='Chicago Taxi | Data dashboard', page_icon='🚕', layout='wide')


def read_table(client, bucket, prefix, columns=None):
    parts = load_parts(client, bucket, prefix, lambda data: parquet.read_table(io.BytesIO(data), columns=columns).to_pandas())
    return pd.concat(parts, ignore_index=True)


@st.cache_data(ttl=60)
def load_data():
    client = boto3.client('s3', endpoint_url=os.getenv('S3_ENDPOINT', 'http://minio:9000'),
                          aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin'),
                          aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin'),
                          region_name='us-east-1')
    bucket = os.getenv('S3_BUCKET', 'taxi-lake')
    daily = read_table(client, bucket, 'gold/daily_revenue/')
    duration = read_table(client, bucket, 'gold/average_trip_duration/')
    zones = read_table(client, bucket, 'gold/pickup_zones/')
    rejected = read_table(client, bucket, 'quarantine/chicago_taxi/', ['rejection_reason'])
    try:
        report = json.loads(client.get_object(Bucket=bucket, Key='quality/latest.json')['Body'].read())
    except ClientError as error:
        if error.response['Error']['Code'] not in ('NoSuchKey', '404', 'NotFound'):
            raise
        report = None
    return daily, duration, zones, rejected, report


st.title('🚕 Chicago Taxi')
st.caption('Analyses et qualité des trajets • données locales dans MinIO')

if st.button('Actualiser les données'):
    load_data.clear()

try:
    daily, duration, zones, rejected, report = load_data()
    if daily.empty:
        st.info('Aucune donnée disponible. Lancez le DAG Airflow pour remplir les tables.')
        st.stop()
except Exception as error:
    st.error('Impossible de charger les données. Vérifiez MinIO et lancez le DAG Airflow si nécessaire.')
    st.caption(str(error))
    st.stop()

daily['trip_date'] = pd.to_datetime(daily['trip_date'])
duration['trip_date'] = pd.to_datetime(duration['trip_date'])
daily = daily.sort_values('trip_date')
duration = duration.sort_values('trip_date')
start_date, end_date = daily['trip_date'].min().date(), daily['trip_date'].max().date()
st.caption(f'Période disponible : {start_date:%d/%m/%Y} – {end_date:%d/%m/%Y}. Les zones couvrent toute cette période.')

overview, quality = st.tabs(['Vue BI', 'Qualité des données'])

with overview:
    trips = int(daily['trip_count'].sum())
    revenue = float(daily['revenue'].sum())
    metric_trips, metric_revenue = st.columns(2)
    metric_trips.metric('Trajets valides', f'{trips:,}')
    metric_revenue.metric('Revenu total', f'${revenue:,.2f}')
    st.caption('Revenu : somme de trip_total, en dollars US.')
    chart_revenue, chart_trips = st.columns(2)
    with chart_revenue:
        st.subheader('Revenu par jour')
        revenue_chart = daily.set_index('trip_date')[['revenue']].astype(float)
        st.line_chart(revenue_chart)
    with chart_trips:
        st.subheader('Trajets par jour')
        st.line_chart(daily.set_index('trip_date')[['trip_count']])
    st.subheader('Durée moyenne par jour')
    st.caption('Durée en minutes.')
    duration_chart = duration.assign(minutes=duration['avg_duration_seconds'] / 60).set_index('trip_date')[['minutes']]
    st.line_chart(duration_chart)
    st.subheader('Top 10 zones de prise en charge')
    top_zones = zones.sort_values(['trip_count', 'pickup_community_area'], ascending=[False, True]).head(10)
    st.bar_chart(top_zones.set_index('pickup_community_area')[['trip_count']])
    st.dataframe(top_zones, hide_index=True, use_container_width=True)
    st.caption('Zones inconnues exclues. Les numéros correspondent aux secteurs communautaires de Chicago.')

with quality:
    st.subheader('Dernière validation de la source')
    if report is None:
        st.info('Aucun rapport de réconciliation disponible. Relancez le DAG pour en créer un.')
    else:
        st.caption(f"Période : {report['start_date']} au {report['end_date_exclusive']} exclu • Exécution : {report['run_id']} • Contrôlé : {report['checked_at_utc']}")
        if report['passed']:
            st.success('Réconciliation et seuil de rejet validés.')
        else:
            st.error('Validation échouée : la réconciliation ou le seuil de rejet ne respecte pas les règles.')
        source_col, accepted_col, invalid_col, duplicate_col = st.columns(4)
        source_col.metric('Lignes source', f"{report['source_rows']:,}")
        accepted_col.metric('Valides', f"{report['valid_rows']:,}")
        invalid_col.metric('Rejetées', f"{report['rejected_rows']:,}")
        duplicate_col.metric('Doublons retirés', f"{report['duplicate_rows']:,}")
        st.caption(f"Taux de rejet : {report['rejection_rate']:.2%} • Seuil : {report['max_rejection_rate']:.2%}. Cette validation précède l'écriture des résultats et ne confirme pas leur publication.")
    st.subheader('Données actuellement stockées')
    st.caption("Ces données peuvent provenir d'une exécution précédente si la dernière validation ou une tâche ultérieure a échoué.")
    reason_counts = rejected['rejection_reason'].value_counts().to_dict()
    summary = quality_summary(int(daily['trip_count'].sum()), reason_counts)
    valid_col, rejected_col, total_col = st.columns(3)
    valid_col.metric('Trajets valides dédupliqués', f"{summary['valid']:,}")
    rejected_col.metric('Lignes rejetées', f"{summary['rejected']:,}")
    total_col.metric('Total affiché', f"{summary['total']:,}")
    st.caption('Le total additionne les trajets valides dédupliqués et les lignes rejetées. Les doublons valides supprimés ne sont pas comptés.')
    st.subheader('Motifs de rejet')
    if reason_counts:
        reason_table = pd.DataFrame([{'Motif': reason, 'Lignes': count} for reason, count in reason_counts.items()])
        st.bar_chart(reason_table.set_index('Motif'))
        st.dataframe(reason_table, hide_index=True, use_container_width=True)
    else:
        st.success('Aucune ligne rejetée.')
