import pendulum

from airflow.decorators import dag

from rxclass.dag_tasks import extract, load

from common_dag_tasks import transform
from airflow_operator import DEFAULT_START_DATE


dag_id = "rxclass"

@dag(
    dag_id=dag_id,
    schedule_interval="0 4 15 * *",  # Runs on the 15th of each month at 3 AM
    start_date=DEFAULT_START_DATE,
    catchup=False,
    # One run at a time. The monthly schedule and a manual run overlapping each
    # hit RxNav together, sustained 429s, and 452 of 125375 concepts were lost
    # (2026-12-15). A second trigger now queues behind the first.
    max_active_runs=1,
)
def rxclass():
    # Main processing task
    extract_task = extract(dag_id)
    load_task = load(extract_task)
    transform_task = transform(dag_id, models_subdir=['staging', 'intermediate'])
    
    extract_task >> load_task >> transform_task

# Instantiate the DAG
dag = rxclass()
