#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Apache Airflow DAG 1: dag_01_initial_setup_full_load
Quy trình nạp toàn lượng ban đầu từ Nguồn đến C360 và Đối soát nghiệm thu:
  task_load_danhmuc >> task_gen_seed >> task_full_load_mirror >> task_build_map_dbhc >> task_full_load_c360 >> task_initial_reconciliation
"""

import os
import sys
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

from p1_source_and_mirror.db_env import get_connection, init_source_and_mirror_schema
from p1_source_and_mirror.full_load_jdbc import run_full_load_all
from p1_source_and_mirror.gen_seed_nhankhau import generate_seed_dataset
from p1_source_and_mirror.load_danhmuc import run_load_danhmuc
from p2_c360_standardization.build_map_dbhc import build_and_refresh_dbhc_maps
from p2_c360_standardization.c360_etl_full_load import run_c360_full_load
from p3_reconciliation_bi_api.reconcile_3_tiers import run_3tier_reconciliation

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "start_date": datetime(2026, 11, 10),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def run_seed_task(num_persons: int = 0) -> Dict[str, Any]:
    """Wrapper chuẩn Airflow: mở kết nối DB, sinh dữ liệu nguồn ban đầu và đóng kết nối an toàn."""
    target_persons = num_persons if num_persons > 0 else int(os.environ.get("SEED_PERSONS", "50000"))
    conn = get_connection()
    try:
        init_source_and_mirror_schema(conn)
        return generate_seed_dataset(conn, num_persons=target_persons, seed=42, batch_size=5000)
    finally:
        conn.close()


def run_initial_reconciliation_task() -> Dict[str, Any]:
    """Đối soát 3 tầng sau Full Load; ném lỗi để Airflow cảnh báo nếu phát hiện lệch."""
    report = run_3tier_reconciliation()
    if report["overall_status"] != "PASSED":
        raise RuntimeError(
            f"Đối soát ban đầu FAILED: tier1={report['tier1_source_vs_mirror']['status']}, "
            f"tier2={report['tier2_mirror_vs_c360']['status']}, "
            f"diff={report['tier2_mirror_vs_c360']['golden_equation_diff']}"
        )
    return report


dag = DAG(
    dag_id="dag_01_initial_setup_full_load",
    default_args=default_args,
    description="Pipeline nạp dữ liệu ban đầu toàn trình (HGD -> Mirror -> C360 -> Đối soát)",
    schedule=None,  # Chạy Manual / On-demand
    catchup=False,
)

task_1_danhmuc = PythonOperator(
    task_id="task_load_danhmuc",
    python_callable=run_load_danhmuc,
    dag=dag,
)

task_2_seed = PythonOperator(
    task_id="task_gen_seed",
    python_callable=run_seed_task,
    dag=dag,
)

task_3_full_load_mirror = PythonOperator(
    task_id="task_full_load_mirror",
    python_callable=run_full_load_all,
    dag=dag,
)

task_4_map_dbhc = PythonOperator(
    task_id="task_build_map_dbhc",
    python_callable=build_and_refresh_dbhc_maps,
    dag=dag,
)

task_5_full_load_c360 = PythonOperator(
    task_id="task_full_load_c360",
    python_callable=run_c360_full_load,
    dag=dag,
)

task_6_reconcile = PythonOperator(
    task_id="task_initial_reconciliation",
    python_callable=run_initial_reconciliation_task,
    dag=dag,
)

task_1_danhmuc >> task_2_seed >> task_3_full_load_mirror >> task_4_map_dbhc >> task_5_full_load_c360 >> task_6_reconcile
