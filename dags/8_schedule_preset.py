from airflow.sdk import dag, task
from pendulum import datetime

@dag(
        dag_id='sheduled_dag'
        , start_date= datetime(year=2026, month=6, day=1, tz="Europe/Moscow")
        , schedule="@daily"
        , is_paused_upon_creation=False
        , catchup=True
)
def sheduled_dag():
    
    @task.python
    def first_task():
        print('This is the first task')

    @task.python
    def second_task():
        print('This is the second task')
    
    @task.python
    def third_task():
        print('This is the third task')

    # Definig task dependencies
    first_task() >> second_task() >> third_task()

# Instantiating DAG
sheduled_dag()