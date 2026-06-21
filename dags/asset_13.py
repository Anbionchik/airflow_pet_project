from airflow.sdk import dag, task, asset
from pendulum import datetime
import os

@asset(
    schedule="@daily"
    , uri="opt/airflow/logs/data/data_exctract.txt"
    , name="extract_data"
)

def fetch_data(self):
    
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    with open(self.uri, 'w') as f:
        f.write(f"Data fetched seccessfully")
    
    print(f"Data written to {self.uri}")