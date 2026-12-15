from datetime import datetime

from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator

@dag(
    dag_id="ods"
    , schedule=None
    , start_date=datetime.now()
    , catchup=False
    ,
)
def get_ods():

    dbt_run = BashOperator(
        task_id="dbt_run"
        , bash_command="cd ../../dbr_project && dbt run --select ods"
        ,
    )

get_ods()
    