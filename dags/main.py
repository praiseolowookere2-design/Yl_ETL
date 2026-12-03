from airflow import DAG
import pendulum
from datetime import datetime, timedelta
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from api.projectwork import get_playlist_id,get_video_id,get_video_data,save_to_json

from data_warehouse.dwh import staging_table,core_table
from data_quality.soda import yt_elt_data_quality

local_tz = pendulum.timezone("Africa/Lagos")

# define variables
staging_schema = "staging"
core_schema = "core"

default_args = {
    "owner": "praise",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    # "retries": 2,
    # "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=15),
   
}
with DAG(
    dag_id="produce_dag",
    default_args=default_args,
    description="DAG to produce JSON file with raw data",
    schedule="0 15 * * *",
    start_date=datetime(2026, 11, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
) as dag_produce:

    # define tasks
    playlist_id = get_playlist_id()
    video_ids = get_video_id(playlist_id)
    extracted_data = get_video_data(video_ids)
    save_json = save_to_json(extracted_data)

    trigger_update_db = TriggerDagRunOperator(
        task_id="trigger_update_db",
        trigger_dag_id="update_db",
    )

    # define dependencies
    playlist_id >> video_ids >> extracted_data >> save_json >> trigger_update_db


with DAG(
    dag_id="update_db",
    default_args=default_args,
    description="DAG to process JSON file and insert data into staging and core schemas",
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
) as dag_update:

    # define tasks
    update_staging = staging_table()
    update_core = core_table()

    trigger_data_quality = TriggerDagRunOperator(
        task_id="trigger_data_quality",
        trigger_dag_id="run_data_quality",
    )

    # define dependencies
    update_staging >> update_core >> trigger_data_quality


with DAG(
    dag_id="run_data_quality",
    default_args=default_args,
    description="DAG to run soda scan",
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
) as dag_quality:

    # define tasks
    scan_staging = yt_elt_data_quality(staging_schema)
    scan_core = yt_elt_data_quality(core_schema)

    # define dependencies
    scan_staging >> scan_core