from datetime import datetime, timedelta
from airflow import DAG

from airflow.operators.python import PythonOperator

default_args = {
    'owner' : 'vivek',
    'retries' : 5,
    'retry_delay' : timedelta(minutes=5)
}


def greet(name, age):
    print(f'Hello World! My name is {name}, and I am {age} years old.')

def get_name():
    return 'Jerry'

with DAG(
    dag_id='python_operator_dag_v03',
    default_args=default_args,
    description='First dag with using Python Operator'
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
) as dag:
    
    # task1 = PythonOperator(
    #     task_id='greet',
    #     python_callable=greet,
    #     op_kwargs={'name': 'Tom', 'age': 20}
    # )

    task2 = PythonOperator(
        task_id='get_name',
        python_callable=get_name
    )

    task2
