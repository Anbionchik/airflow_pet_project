from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
        dag_id='sheduled_dag_cron'
        , start_date=datetime(year=2026, month=6, day=1, tz="Europe/Moscow")
        , schedule=CronTriggerTimetable("0 16 * * MON-FRI", timezone="Europe/Moscow")
        , end_date=datetime(year=2026, month=6, day=30, tz="Europe/Moscow")
        , is_paused_upon_creation=False
        , catchup=True
)
def sheduled_dag_cron():
    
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
sheduled_dag_cron()