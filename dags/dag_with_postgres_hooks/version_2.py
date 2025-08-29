import csv
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator 
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    'owner': 'vivek',
    'retries': 5,
    'retry_deley': timedelta(minutes=10)
}

def postgres_to_s3(ds_nodash, next_ds_nodash):
    #step 1: query data from postgresql db and save into text file
    hook = PostgresHook(postgres_conn_id="postgres_localhost")
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("select * from orders where date >= %s and date < %s", (ds_nodash, next_ds_nodash))
    with open(f"dags/get_orders_{ds_nodash}.txt", "w") as f:
        csv_writer = csv.writer(f)
        csv_writer.writerow([i[0] for i in cursor.description])
        csv_writer.writerows(cursor)
    cursor.close()
    conn.close()
    logging.info("Saved orders data in text: %s", f"dags/get_orders_{ds_nodash}.txt")
    #step 2: upload text file to s3

with DAG(
    dag_id="dag_with_postgres_hooks_v02",
    default_args=default_args,
    schedule_interval='@daily'
) as dag:
    task1 = PythonOperator(
        task_id="postgres_to_s3",
        python_callable=postgres_to_s3
    )

    task1   