import json
import os
from datetime import datetime, timedelta

import pendulum
from airflow.sdk import TaskGroup, dag, task

local_tz = pendulum.timezone("Europe/Moscow")

DBT_DIR = "/opt/airflow/dbt_lake"
COMMON = f"--profiles-dir {DBT_DIR} --no-use-colors"
DBT = os.environ.get("DBT_BIN", "dbt")

STATE_KEY = "medallion_bronze_state"

default_args = {
    "owner": "karina",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _variable():
    try:
        from airflow.sdk import Variable
    except ImportError:
        from airflow.models import Variable
    return Variable


def _read_state() -> dict[str, str]:
    try:
        raw = _variable().get(STATE_KEY)
    except Exception:  # noqa: BLE001 - any failure means "run dbt", never skip
        return {}
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return {}


@dag(
    dag_id="medallion_pipeline",
    description="Postgres -> bronze -> dbt: silver -> gold in ClickHouse",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "lakehouse", "dbt"],
    default_args=default_args,
    doc_md=__doc__,
)
def medallion_pipeline():

    @task
    def get_tables() -> list[str]:
        from pipelines.bronze.extract_to_bronze import ALL_TABLES

        return ALL_TABLES

    @task(max_active_tis_per_dagrun=3)
    def bronze(table: str, ds: str | None = None) -> dict:
        from pipelines.bronze.extract_to_bronze import extract_to_bronze

        results = extract_to_bronze(tables=[table], dt=ds)
        return results[0]

    @task.branch
    def check_data(results: list[dict], ds: str | None = None) -> str:
        previous = _read_state()
        changed = [
            item["table"]
            for item in results
            if item.get("md5") and previous.get(item["table"]) != item["md5"]
        ]

        if changed:
            print(f"{len(changed)} changed table(s) for {ds}: {sorted(changed)}")
            return "dbt.build_silver"

        print(f"no table changed for {ds} —> skipping dbt")
        return "notify_unchanged"

    @task
    def notify_unchanged(ds: str | None = None) -> None:
        print(f"[medallion] nothing changed for {ds}; silver/gold left untouched")

    @task.bash(task_id="build_silver")
    def dbt_silver() -> str:
        return (
            f"cd {DBT_DIR} && {DBT} build --target ch_prod "
            f"--select tag:silver {COMMON}"
        )

    @task.bash(task_id="build_gold")
    def dbt_gold() -> str:
        return (
            f"cd {DBT_DIR} && {DBT} build --target ch_prod --select tag:gold {COMMON}"
        )

    @task.bash(task_id="docs")
    def dbt_docs() -> str:
        return f"cd {DBT_DIR} && {DBT} docs generate --target ch_prod {COMMON}"

    @task(trigger_rule="none_failed_min_one_success")
    def finish(results: list[dict], ds: str | None = None) -> None:
        total = 0
        for item in sorted(results, key=lambda r: r["table"]):
            total += item["rows"]
            print(f"  {item['table']:<38} {item['rows']:>8} rows  {item['key'] or '-'}")
        print(f"[medallion] {ds}: {len(results)} tables, {total} rows")

        state = {item["table"]: item["md5"] for item in results if item.get("md5")}
        _variable().set(STATE_KEY, json.dumps(state))

    tables = get_tables()

    with TaskGroup("bronze", default_args={"pool": "bronze_extract"}):
        bronze_tasks = bronze.expand(table=tables)

    branch = check_data(bronze_tasks)

    with TaskGroup("dbt", default_args={"pool": "clickhouse"}):
        silver = dbt_silver()
        gold = dbt_gold()
        docs = dbt_docs()
        silver >> gold >> docs

    unchanged = notify_unchanged()
    done = finish(bronze_tasks)

    branch >> silver
    branch >> unchanged
    docs >> done
    unchanged >> done


medallion_pipeline()
