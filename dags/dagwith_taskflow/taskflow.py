from datetime import datetime, timedelta

from airflow.decorators import dag, task


default_args = {
    'owner': 'vivek',
    'retries': 5,
    'retry_delay': timedelta(minutes=5)
}

@dag(dag_id='dag_with_taskflow_api_v01', 
        default_args=default_args, 
        start_date=datetime(2023, 1, 1), 
        schedule_interval='@daily')

def hello_world_etl():
    

    @task()
    def get_name():
        return "Jerry"

    @task()
    def get_age():
        return 30

    @task()
    def greet(name, age):
        print(f"Hello {name}, you are {age} years old.")

    name = get_name()
    age = get_age()