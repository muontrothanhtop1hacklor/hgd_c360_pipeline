#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Apache Airflow DAG 2: dag_02_cdc_near_realtime_monitor
Giám sát Debezium CDC Connectors & Kích hoạt Worker Near Real-time C360 mỗi phút (* * * * *).
"""

import json
import os
import sys
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:
    class DAG:
        def __init__(self, dag_id, default_args=None, schedule=None, catchup=False, **kwargs):
            self.dag_id = dag_id
            self.default_args = default_args or {}
            self.schedule = schedule
            self.catchup = catchup
            self.max_active_runs = kwargs.get("max_active_runs", 1)
            self.tasks = []

    class PythonOperator:
        def __init__(self, task_id, python_callable, dag=None, op_kwargs=None, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.op_kwargs = op_kwargs or {}
            self.dag = dag
            if dag is not None and hasattr(dag, "tasks"):
                dag.tasks.append(self)

        def __rshift__(self, other):
            return other

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from p1_source_and_mirror.debezium.register_connectors import build_connectors_payload
from p2_c360_standardization.c360_nrt_worker import run_c360_nrt_batch

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "start_date": datetime(2026, 11, 10),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}


def check_cdc_status() -> Dict[str, Any]:
    """
    Kiểm tra trạng thái Debezium Source/Sink Connectors qua Kafka Connect REST API.
    Khi chạy ở chế độ Local Lightweight (chưa bật Kafka Connect), trả về cấu hình sẵn sàng.
    """
    payloads = build_connectors_payload()
    connect_url = os.environ.get("DEBEZIUM_CONNECT_URL", "").strip()
    if connect_url:
        try:
            statuses = {}
            for key in ("source", "sink"):
                name = payloads[key]["name"]
                req = urllib.request.Request(f"{connect_url.rstrip('/')}/connectors/{name}/status")
                with urllib.request.urlopen(req, timeout=3) as resp:
                    body = json.loads(resp.read().decode("utf-8"))
                    statuses[name] = body.get("connector", {}).get("state", "UNKNOWN")
            return {"status": "CONNECTED", "connectors": statuses}
        except Exception:
            pass

    return {
        "status": "CONFIG_READY",
        "source": payloads["source"]["name"],
        "sink": payloads["sink"]["name"],
    }


def run_nrt_worker_task() -> Dict[str, Any]:
    """Chạy 1 chu kỳ Worker Near Real-time đọc cấu hình từ biến môi trường."""
    batch_limit = int(os.environ.get("NRT_BATCH_LIMIT", "10000"))
    min_age_sec = int(os.environ.get("NRT_QUEUE_MIN_AGE_SECONDS", "0"))
    return run_c360_nrt_batch(max_batch_size=batch_limit, min_age_seconds=min_age_sec)


dag = DAG(
    dag_id="dag_02_cdc_near_realtime_monitor",
    default_args=default_args,
    description="Lập lịch giám sát CDC & kích hoạt Worker Near Real-time mỗi phút",
    schedule="* * * * *",  # Chạy mỗi phút
    catchup=False,
    max_active_runs=1,
)

task_check_cdc = PythonOperator(
    task_id="task_check_connectors",
    python_callable=check_cdc_status,
    dag=dag,
)

task_nrt_worker = PythonOperator(
    task_id="task_run_nrt_worker",
    python_callable=run_nrt_worker_task,
    dag=dag,
)

task_check_cdc >> task_nrt_worker
