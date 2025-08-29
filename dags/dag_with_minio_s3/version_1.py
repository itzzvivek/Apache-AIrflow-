from datetime import datetime, timedelta

from airflow import DAG

from airlfow.providers.amazon.aws.sensor.s3_key import S3KeySensor

default_args = {
    'owner': 'vivek',
    'retry': '5',
    'retry_delay': timedelta(minutes=5)
}

with DAG(
    default_args=default_args,
    dag_id='dag_with_minio_s3_v01',
    start_date=datetime(2021, 1, 1),
    schedule_interval='@daily'
) as dag:
    pass