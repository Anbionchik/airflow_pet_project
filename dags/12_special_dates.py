from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventsTimetable

special_dates = EventsTimetable(
    event_dates=[
        datetime(2026, 1, 1)
        , datetime(2026, 1, 1)
        , datetime(2026, 2, 20)
        , datetime(2026, 4, 20)
        , datetime(2026, 7, 30)
    ]
)

@dag(
    schedule=special_dates
    , start_date=datetime(year=2026, month=1, day=1, tz="Europe/Moscow")
    , end_date=datetime(year=2027, month=6, day=30, tz="Europe/Moscow")
    , catchup=True
)

def special_dates_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs['logical_date']
        print(f"Running task for special event on {execution_date}")
    
    spicial_event = special_event_task()

special_dates_dag()