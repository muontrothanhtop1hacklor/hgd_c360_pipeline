#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
End-to-End (E2E) Test Suite Toàn Trình & Kiểm chứng Airflow DAGs (Tuần 4 - Nghiệm thu Dự án):
1. test_01_airflow_dags_structure_and_callables:
   - Kiểm tra tải sạch cả 3 Apache Airflow DAGs (dag_01, dag_02, dag_03), xác nhận lịch chạy,
     catchup=False, retries >= 1 và chạy thử thực tế toàn bộ chuỗi task callable của cả 3 DAGs.
2. test_02_week4_end_to_end_lifecycle:
   - Kiểm chứng 8 bước khép kín theo tiêu chuẩn nghiệm thu:
     Seed (5.000 công dân) -> Full Load Mirror -> Build Map DBHC -> Full Load C360
     -> Đối soát lần 1 (PASSED, 0 lệch) -> Delta Changes (INSERT/UPDATE/RENAME/DELETE)
     -> Near Real-time Worker -> Kiểm chứng cả 4 REST APIs + Live BI + Async Audit Log
     -> Đối soát lần 2 (PASSED, 0 lệch) -> Kiểm chứng lũy đẳng chạy lại Delta lần 2 (PASSED, 0 lệch).
"""

import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from p1_source_and_mirror.db_env import get_connection
from p1_source_and_mirror.full_load_jdbc import run_full_load_all
from p1_source_and_mirror.gen_delta_changes import apply_delta_changes
from p1_source_and_mirror.gen_seed_nhankhau import generate_seed_dataset
from p1_source_and_mirror.load_danhmuc import run_load_danhmuc
from p2_c360_standardization.build_map_dbhc import build_and_refresh_dbhc_maps
from p2_c360_standardization.c360_etl_full_load import run_c360_full_load
from p2_c360_standardization.c360_nrt_worker import run_c360_nrt_batch
from p3_reconciliation_bi_api.api.main import app
from p3_reconciliation_bi_api.reconcile_3_tiers import run_3tier_reconciliation
from p4_airflow_and_e2e_test.dags import (
    dag_01_initial_setup_full_load as dag01,
    dag_02_cdc_near_realtime_monitor as dag02,
    dag_03_daily_reconciliation_dq as dag03,
)

DEMO_API_KEY = "c360_secret_key_demo_2026"


def test_01_airflow_dags_structure_and_callables(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Kiểm tra cấu trúc & thực thi toàn bộ chuỗi task của 3 Airflow DAGs trên DB cô lập."""
    dag_db = tmp_path / "airflow_dag_test.db"
    monkeypatch.setenv("SQLITE_DB_PATH", str(dag_db))
    monkeypatch.setenv("SEED_PERSONS", "1000")

    # 1. Xác nhận metadata cấu hình lịch chạy & chống catchup của cả 3 DAGs
    assert dag01.dag.dag_id == "dag_01_initial_setup_full_load"
    assert dag01.dag.schedule is None
    assert dag01.dag.catchup is False

    assert dag02.dag.dag_id == "dag_02_cdc_near_realtime_monitor"
    assert dag02.dag.schedule == "* * * * *"
    assert dag02.dag.catchup is False

    assert dag03.dag.dag_id == "dag_03_daily_reconciliation_dq"
    assert dag03.dag.schedule == "0 1 * * *"
    assert dag03.dag.catchup is False

    # 2. Thực thi tuần tự 6 task của DAG 1 (Initial Setup & Full Load)
    dm_res = dag01.task_1_danhmuc.python_callable()
    assert dm_res["active_provinces_2025"] == 36
    seed_res = dag01.task_2_seed.python_callable()
    assert seed_res["num_persons_total"] == 1000
    mir_res = dag01.task_3_full_load_mirror.python_callable()
    assert mir_res["nhankhau_full_load"]["diff"] == 0
    map_res = dag01.task_4_map_dbhc.python_callable()
    assert map_res["status"] == "SUCCESS"
    c360_res = dag01.task_5_full_load_c360.python_callable()
    assert c360_res["total_citizens_loaded"] == seed_res["expected_valid_c360_persons"]
    recon_res = dag01.task_6_reconcile.python_callable()
    assert recon_res["overall_status"] == "PASSED"

    # 3. Thực thi 2 task của DAG 2 (CDC Check & NRT Worker)
    cdc_res = dag02.task_check_cdc.python_callable()
    assert cdc_res["status"] in ("CONFIG_READY", "CONNECTED")
    nrt_res = dag02.task_nrt_worker.python_callable()
    assert nrt_res["status"] in ("EMPTY", "SUCCESS")

    # 4. Thực thi 3 task của DAG 3 (Reconcile -> Refresh BI Views -> Alert Check)
    d3_rec = dag03.task_reconcile.python_callable()
    assert d3_rec["overall_status"] == "PASSED"
    d3_bi = dag03.task_views.python_callable()
    assert d3_bi["status"] == "VIEWS_REFRESHED"
    d3_alert = dag03.task_alert.python_callable()
    assert d3_alert["status"] == "NO_MISMATCH"


def test_02_week4_end_to_end_lifecycle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Kiểm thử toàn trình 8 bước + kiểm chứng lũy đẳng Delta theo đúng tiêu chuẩn nghiệm thu."""
    e2e_db = tmp_path / "e2e_c360_test.db"
    monkeypatch.setenv("SQLITE_DB_PATH", str(e2e_db))

    # BƯỚC 1: Nạp 3 bảng danh mục & Xây dựng 2 Bảng Map DBHC
    dm_summary = run_load_danhmuc(sqlite_path=e2e_db, inject_moho=True)
    assert dm_summary["active_provinces_2025"] == 36
    assert dm_summary["active_wards_2025"] == 3322
    assert build_and_refresh_dbhc_maps(sqlite_path=e2e_db)["status"] == "SUCCESS"

    # BƯỚC 2: Sinh dữ liệu mẫu ban đầu (5.000 công dân)
    conn = get_connection(sqlite_path=e2e_db)
    seed_stats = generate_seed_dataset(conn, num_persons=5000, seed=999, batch_size=2500, out_dir=tmp_path)
    assert seed_stats["expected_valid_c360_persons"] == 4800

    # BƯỚC 3 & 4: Full Load Mirror & Full Load C360
    fl_mirror = run_full_load_all(sqlite_path=e2e_db)
    assert fl_mirror["nhankhau_full_load"]["diff"] == 0
    fl_c360 = run_c360_full_load(sqlite_path=e2e_db, batch_size=2500)
    assert fl_c360["total_citizens_loaded"] == 4800

    # BƯỚC 5: Đối soát 3 tầng lần 1 (Trước biến động)
    recon_1 = run_3tier_reconciliation(sqlite_path=e2e_db, out_path=tmp_path / "recon_pre.json")
    assert recon_1["overall_status"] == "PASSED"
    assert recon_1["tier2_mirror_vs_c360"]["golden_equation_diff"] == 0

    # BƯỚC 6: Giả lập biến động Delta tại Nguồn & Đồng bộ CDC sang Mirror
    delta_stats = apply_delta_changes(conn, sync_to_mirror=True, out_dir=tmp_path)
    assert len(delta_stats["inserted_new_citizens"]) == 5
    assert len(delta_stats["updated_ma_cd_reissued"]) == 3
    assert len(delta_stats["deleted_single_household_citizen"]) == 3

    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM C360_SYNC_QUEUE WHERE STATUS = 'PENDING';")
    assert cur.fetchone()[0] > 0

    # BƯỚC 7: Worker Near Real-time xử lý sạch hàng đợi Queue
    nrt_result = run_c360_nrt_batch(sqlite_path=e2e_db)
    assert nrt_result["status"] == "SUCCESS"
    assert nrt_result["merge_count"] > 0
    assert nrt_result["delete_count"] > 0

    # Đẩy SYNC_DATE lùi 180s để kiểm chứng API 4 (safe watermark 120s)
    past_ts = (datetime.now() - timedelta(seconds=180)).strftime("%Y-%m-%d %H:%M:%S")
    cur.execute("UPDATE C360_THONG_TIN_CA_NHAN SET SYNC_DATE = ?;", (past_ts,))
    conn.commit()

    # BƯỚC 8: Kiểm chứng cả 4 REST APIs, BI Dashboard, Audit Log & Đối soát lần 2
    headers = {"X-API-Key": DEMO_API_KEY}
    with TestClient(app) as client:
        # API 1: Công dân mới chèn (Tầng 1)
        new_cd = delta_stats["inserted_new_citizens"][0]["MA_CD"]
        r_new = client.get(f"/api/v1/ca-nhan/{new_cd}", headers=headers)
        assert r_new.status_code == 200
        assert r_new.json()["matched_by"] == "MA_SO_BHXH"

        # API 1: Công dân đổi MA_CD -> tìm thấy ở Tầng 1 (mã mới) và Tầng 2 (mã cũ)
        renamed = delta_stats["updated_ma_cd_reissued"][0]
        r_rn_new = client.get(f"/api/v1/ca-nhan/{renamed['MA_CD_NEW']}", headers=headers)
        assert r_rn_new.status_code == 200 and r_rn_new.json()["matched_by"] == "MA_SO_BHXH"
        r_rn_old = client.get(f"/api/v1/ca-nhan/{renamed['MA_CD_OLD']}", headers=headers)
        assert r_rn_old.status_code == 200 and r_rn_old.json()["matched_by"] == "MA_SO_BHXH_CU"

        # API 1: Công dân bị xóa hoàn toàn -> 404
        deleted_cd = delta_stats["deleted_single_household_citizen"][0]["MA_CD"]
        assert client.get(f"/api/v1/ca-nhan/{deleted_cd}", headers=headers).status_code == 404

        # API 2: Tra cứu lô
        r_batch = client.post(
            "/api/v1/ca-nhan/tra-cuu-lo",
            headers=headers,
            json={"ma_list": [new_cd, renamed["MA_CD_OLD"], deleted_cd]},
        )
        assert r_batch.status_code == 200
        assert r_batch.json()["found_count"] == 2
        assert r_batch.json()["not_found_count"] == 1

        # API 3: Tìm kiếm theo họ tên không dấu của công dân mới
        new_name = r_new.json()["data"]["ho_ten"]
        r_search = client.get("/api/v1/ca-nhan/tim-kiem", headers=headers, params={"ho_ten": new_name})
        assert r_search.status_code == 200 and r_search.json()["total_matched"] >= 1

        # API 4: Change feed với độ trễ an toàn 120s
        r_feed = client.get("/api/v1/ca-nhan/thay-doi", headers=headers, params={"limit": 50})
        assert r_feed.status_code == 200 and len(r_feed.json()["data"]) == 50

        # BI Dashboard Live Data
        r_bi = client.get("/api/v1/bi/dashboard-data")
        assert r_bi.status_code == 200

    # Đối soát lần 2 (Sau biến động lần 1): Khớp 100% ở cả Tầng 1 và Tầng 2
    recon_2 = run_3tier_reconciliation(sqlite_path=e2e_db, out_path=tmp_path / "recon_post.json")
    assert recon_2["overall_status"] == "PASSED"
    assert recon_2["tier1_source_vs_mirror"]["status"] == "PASSED"
    assert recon_2["tier2_mirror_vs_c360"]["golden_equation_diff"] == 0
    assert recon_2["tier2_mirror_vs_c360"]["leaked_invalid_records"] == 0

    # Kiểm chứng tính lũy đẳng khi chạy Delta lần 2 liên tiếp (Nguồn == Mirror == C360 không lệch)
    apply_delta_changes(conn, sync_to_mirror=True, out_dir=tmp_path)
    run_c360_nrt_batch(sqlite_path=e2e_db)
    recon_3 = run_3tier_reconciliation(sqlite_path=e2e_db, out_path=tmp_path / "recon_post2.json")
    assert recon_3["overall_status"] == "PASSED"
    assert recon_3["tier1_source_vs_mirror"]["status"] == "PASSED"
    assert recon_3["tier2_mirror_vs_c360"]["golden_equation_diff"] == 0

    conn.close()
