#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Apache Airflow DAG 3: dag_03_daily_reconciliation_dq
Lập lịch đối soát 3 tầng, làm mới 5 BI Data Mart Views và cảnh báo nếu lệch dữ liệu (01:00 AM hàng ngày).
"""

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

from p3_reconciliation_bi_api.metabase_setup import build_bi_datamart_and_snapshot
from p3_reconciliation_bi_api.reconcile_3_tiers import run_3tier_reconciliation

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "start_date": datetime(2026, 11, 10),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def refresh_bi_datamart_task() -> Dict[str, Any]:
    """Làm mới 5 Data Mart Views BI & cập nhật snapshot báo cáo chất lượng dữ liệu."""
    snap = build_bi_datamart_and_snapshot()
    return {
        "status": "VIEWS_REFRESHED",
        "total_citizens": snap["group1_demographics"]["total_citizens"],
        "clean_pct": snap["group2_data_quality"]["clean_pct"],
    }


def alert_if_mismatch_task() -> Dict[str, Any]:
    """Đọc kết quả đối soát mới nhất; ném RuntimeError để kích hoạt cảnh báo Airflow nếu lệch."""
    report = run_3tier_reconciliation()
    if report["overall_status"] != "PASSED":
        t1 = report["tier1_source_vs_mirror"]["status"]
        t2 = report["tier2_mirror_vs_c360"]
        raise RuntimeError(
            f"[ALERT_MISMATCH] Phát hiện sai lệch đối soát 3 tầng! "
            f"Tier1={t1}, GoldenDiff={t2['golden_equation_diff']}, "
            f"Leaked={t2['leaked_invalid_records']}, Missing={t2['missing_valid_records']}"
        )
    return {"status": "NO_MISMATCH", "total_citizens": report["tier2_mirror_vs_c360"]["c360_total_citizens"]}


dag = DAG(
    dag_id="dag_03_daily_reconciliation_dq",
    default_args=default_args,
    description="Đối soát dữ liệu 3 tầng, cập nhật BI Views và cảnh báo lệch số liệu hàng ngày",
    schedule="0 1 * * *",  # 01:00 AM hàng ngày
    catchup=False,
)

task_reconcile = PythonOperator(
    task_id="task_reconcile_all_tiers",
    python_callable=run_3tier_reconciliation,
    dag=dag,
)

task_views = PythonOperator(
    task_id="task_generate_dq_metrics",
    python_callable=refresh_bi_datamart_task,
    dag=dag,
)

task_alert = PythonOperator(
    task_id="task_alert_if_mismatch",
    python_callable=alert_if_mismatch_task,
    dag=dag,
)

task_reconcile >> task_views >> task_alert
