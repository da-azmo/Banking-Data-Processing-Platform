from datetime import datetime
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent / "src" / "pipelines" / "raw"))

from pipeline_from_api_to_minio import pipeline_api

from airflow.sdk import dag, task

@dag(
    dag_id="data_from_api_dag"
    , schedule=None
    , start_date=datetime.now()
    , catchup=False
    ,
)

def get_data_from_api_dag():

    @task
    def run_pipeline():
        pipeline_api()
    
    run_pipeline()

get_data_from_api_dag()