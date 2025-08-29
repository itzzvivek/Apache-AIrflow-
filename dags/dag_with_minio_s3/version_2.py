from datetime import datetime, timedelta

from airflow import DAG

from airflow.providers.amazon.aws.sensor.s3_key import S3KeySensor # from apache airflow documents

default_args = {
    'owner': 'vivek',
    'retry': '5',
    'retry_delay': timedelta(minutes=5)
}

with DAG(
    default_args=default_args,
    dag_id='dag_with_minio_s3_v02',
    start_date=datetime(2021, 1, 1),
    schedule_interval='@daily'
) as dag:
    task1 = S3KeySensor(
        task_id='sensor_minio_s3',
        bucket_name='airflow',
        bucket_key='data.csv',
        aws_conn_id='minio_conn', # go apache webserver admin and create connection for minio aws s3
        mode='poke',
        poke_interval=5,
        timeout=30
    )