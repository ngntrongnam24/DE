"""Kiểm tra email cảnh báo: chạy tay với conf {"mode": "success" | "failed" | "killed"} rồi xem thư ở Mailpit / hộp thư nhận."""

import pendulum

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from dag_common import notify_failure, notify_success


with DAG(
    dag_id="alert_smoke_test",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    params={
        "mode": Param("success", type="string", enum=["success", "failed", "killed"]),
    },
    on_success_callback=notify_success,
    on_failure_callback=notify_failure,
):
    BashOperator(
        task_id="probe",
        env={"TEST_MODE": "{{ dag_run.conf.get('mode', 'success') }}"},
        append_env=True,
        bash_command="""
            case "$TEST_MODE" in
                success) exit 0 ;;
                failed) exit 1 ;;
                killed) kill -KILL "$$" ;;
                *) exit 2 ;;
            esac
        """,
    )