from datetime import datetime
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent / "src/pipelines/staging"))

from pipeline_from_minio_to_postgre import pipeline_staging

from airflow.sdk import dag, task

@dag(
    dag_id="staging"
    , schedule=None
    , start_date=datetime.now()
    , catchup=False
    ,
)
def get_data_to_staging():

    @task
    def run_pipeline():
        pipeline_staging()
    
    run_pipeline()

get_data_to_staging()