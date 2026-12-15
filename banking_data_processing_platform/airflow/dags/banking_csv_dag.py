from datetime import datetime
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent / "src/pipelines/raw"))

from pipeline_from_csv_to_minio import pipeline_csv

from airflow.sdk import dag, task


@dag(
    dag_id="data_from_csv_dag"
    , schedule=None
    , start_date=datetime(2026, 12, 1)
    , catchup=False
    ,
)

def get_data_from_csv_dag():

    @task
    def run_pipeline():
        pipeline_csv()
    
    return run_pipeline()

get_data_from_csv_dag()