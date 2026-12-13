import pendulum

from airflow_operator import create_dag, DEFAULT_START_DATE
from airflow.providers.postgres.operators.postgres import PostgresOperator

from airflow.decorators import task
from airflow.exceptions import AirflowSkipException

from common_dag_tasks import transform, generate_sql_list, get_ds_folder, get_data_folder
from sagerx import get_dataset, read_sql_file

dag_id = "nber_fips_crosswalk"

# data.nber.org is a university-hosted static site and goes down for days at a time. An outage is
# not a defect in this DAG, so it must not turn the warehouse health row red on day one (Omar,
# 2026-12-12: "Skip quietly, red after 7 days"). It is also not allowed to hide: the extract task
# is marked SKIPPED with the reason in its log, and the tag below tells
# rxreport-data/warehouse/ops/airflow-health.sh to read a run with no successful task as "skipping"
# and to turn the row red once the last REAL success is more than 7 days old. Remove the tag and
# every skipped run reads as an ordinary green one again, so keep the two together.
SKIP_TAG = "rx-skip-on-outage"


def outage_reason(exc):
    """A sentence if `exc` means "the source is unreachable right now", else None.

    Only a connection failure, a timeout or an HTTP 5xx counts. A 4xx (the file moved), a
    truncated or corrupt download and anything else is a real error and must fail the task.
    """
    import requests

    if isinstance(exc, requests.exceptions.Timeout):
        return f"timed out: {exc}"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return f"connection failed: {exc}"
    if isinstance(exc, requests.exceptions.HTTPError):
        resp = getattr(exc, "response", None)
        code = getattr(resp, "status_code", None)
        if code is not None and code >= 500:
            return f"HTTP {code} from the server"
    return None


def fetch_or_skip(fetch, source):
    """Run `fetch()`; an outage becomes a SKIPPED task, anything else propagates and fails."""
    try:
        return fetch()
    except Exception as exc:
        reason = outage_reason(exc)
        if reason is None:
            raise
        raise AirflowSkipException(
            f"{source} unreachable ({reason}); skipping this run, the last loaded crosswalk stays in "
            f"place. The warehouse health row turns red when the last success is over 7 days old."
        ) from exc

dag = create_dag(
    dag_id=dag_id,
    schedule="0 4 * * *",
    start_date=DEFAULT_START_DATE,
    catchup=False,
    concurrency=2,
    tags=[SKIP_TAG],
)

with dag:
    url= "https://data.nber.org/ssa-fips-state-county-crosswalk/2025/ssa_fips_state_county_2025.csv"
    ds_folder = get_ds_folder(dag_id)

    @task(task_id="extract")
    def extract_task_fn(dag_id, url) -> str:
        data_folder = get_data_folder(dag_id)
        path = fetch_or_skip(lambda: get_dataset(url, data_folder), "data.nber.org")
        print(f"Extraction Completed! Data saved in folder: {data_folder}")
        return path

    extract_task = extract_task_fn(dag_id, url)
    transform_task = transform(dag_id)

    sql_tasks = []
    for sql in generate_sql_list(dag_id):
        sql_path = ds_folder / sql
        task_id = sql[:-4] #remove .sql
        sql_task = PostgresOperator(
            task_id=task_id,
            postgres_conn_id="postgres_default",
            sql=read_sql_file(sql_path).format(data_path=extract_task),
            dag=dag
        )
        sql_tasks.append(sql_task)
        
    extract_task >> sql_tasks >> transform_task
