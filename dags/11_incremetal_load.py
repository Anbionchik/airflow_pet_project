from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
        schedule=CronDataIntervalTimetable("@daily", timezone="Europe/Moscow")
        , start_date=datetime(year=2026, month=6, day=1, tz="Europe/Moscow")
        , end_date=datetime(year=2026, month=6, day=30, tz="Europe/Moscow")
        , catchup=True
)
def incremental_data_fetch():

    @task.python
    def incremental_data_fetch(**kwargs):
        date_interval_start = kwargs['data_interval_start']
        date_interval_end = kwargs['data_interval_end']
        print(f"Fetching data from {date_interval_start} to {date_interval_end}")

    @task.bash
    def incremental_data_process():
        return "echo 'Processing incremental data from {{ data_interval_start }} to {{ data_interval_end }}'"
    
    incremental_data_fetch() >> incremental_data_process()

incremental_data_fetch()