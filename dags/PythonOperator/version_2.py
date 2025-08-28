from datetime import datetime, timedelta
from airflow import DAG

from airflow.operators.python import PythonOperator

default_args = {
    'owner' : 'vivek',
    'retries' : 5,
    'retry_delay' : timedelta(minutes=5)
}


Version2
def greet(name, age):
    print(f'Hello World! My name is {name}, and I am {age} years old.')


with DAG(
    dag_id='python_operator_dag_v02',
    default_args=default_args,
    description='First dag with using Python Operator'
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
) as dag:
    
    task1 = PythonOperator(
        task_id='greet',
        python_callable=greet,
        op_kwargs={'name': 'John', 'age': 30}
    )

    task1



# Flow of this PythonOperator tut
# v1. greet function
# v2. greet_name and age
# v3. get the name saw the key value in xcom_pull
# v4. pull the name form get_name function into greet