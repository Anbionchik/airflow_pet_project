from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
        dag_id='sheduled_dag_delta'
        , start_date=datetime(year=2026, month=6, day=1, tz="Europe/Moscow")
        , schedule=DeltaTriggerTimetable(duration(days=3))
        , end_date=datetime(year=2026, month=6, day=30, tz="Europe/Moscow")
        , is_paused_upon_creation=False
        , catchup=True
)
def sheduled_dag_delta():
    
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
sheduled_dag_delta()