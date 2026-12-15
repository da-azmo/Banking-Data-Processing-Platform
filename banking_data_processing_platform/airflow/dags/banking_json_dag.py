from datetime import datetime
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent / "src/pipelines/raw"))

from pipeline_from_json_to_minio import pipeline_json

from airflow.sdk import dag, task

@dag(
    dag_id="data_from_json_dag"
    , schedule=None
    , start_date=datetime.now()
    , catchup=False
    ,
)

def get_data_from_json_dag():

    @task
    def run_pipeline():
        pipeline_json()
    
    run_pipeline()

get_data_from_json_dag()