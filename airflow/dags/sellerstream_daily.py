from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta

from airflow.decorators import dag, task

ROOT = os.environ.get("SELLERSTREAM_ROOT", "/opt/airflow/sellerstream")


@dag(schedule="0 6 * * *", start_date=datetime(2026, 1, 1), catchup=False,
     default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
     tags=["portfolio", "sales-data"])
def sellerstream_daily():
    @task
    def load(batch_date: str):
        subprocess.run(["python", "-m", "sellerstream.pipeline", "--batch-date", batch_date],
                       cwd=ROOT, check=True)

    @task
    def report():
        subprocess.run(["python", "-m", "sellerstream.report"], cwd=ROOT, check=True)

    report.override(trigger_rule="all_success")().set_upstream(load("{{ ds }}"))


sellerstream_daily()
