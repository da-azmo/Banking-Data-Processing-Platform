from datetime import datetime

from airflow.sdk import dag, Asset
from airflow.providers.standard.operators.bash import BashOperator

@dag(
    dag_id="dds"
    , schedule=None
    , start_date=datetime.now()
    , catchup=False
    ,
)
def get_dds():

    dbt_run = BashOperator(
        task_id="dbt_run"
        , bash_command="cd ../../dbr_project && dbt run --select dds"
        ,
    )

get_dds()
    