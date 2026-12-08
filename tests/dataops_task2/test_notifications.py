"""Unit tests for DataOps multi-channel alerting callbacks (Email, Telegram, Slack)."""

import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

# Thiết lập môi trường tạm cho Airflow trên Windows trước khi import
if os.name == "nt":
    airflow_home = Path(tempfile.gettempdir()) / "project-de-airflow-test"
    airflow_home.mkdir(parents=True, exist_ok=True)
    os.environ["AIRFLOW_HOME"] = str(airflow_home)
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "sqlite:////tmp/test_airflow.db"
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

# Đảm bảo src nằm trong sys.path
SRC_DIR = Path(__file__).resolve().parents[2] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import common.alerting as alerting


def test_get_email_recipients_from_env(monkeypatch):
    monkeypatch.setenv("DATAOPS_ALERT_RECIPIENTS", '["ops@example.com", "de@example.com"]')
    recipients = alerting.get_email_recipients()
    assert recipients == ["ops@example.com", "de@example.com"]


def test_task_failure_email_alert(monkeypatch):
    mock_send_email = Mock()
    monkeypatch.setattr(alerting, "get_email_recipients", lambda: ["ops@example.com"])
    monkeypatch.setattr(alerting, "send_email", mock_send_email)

    ti = SimpleNamespace(
        dag_id="bronze_ingestion",
        task_id="submit_oracle_bronze",
        try_number=2,
        log_url="http://airflow.example:8080/log",
    )
    context = {
        "ti": ti,
        "dag_run": SimpleNamespace(run_id="manual__2026-12-01"),
        "exception": RuntimeError("ORA-00942: table or view does not exist"),
    }

    alerting.notify_task_failure(context)

    assert mock_send_email.called
    kwargs = mock_send_email.call_args.kwargs
    assert kwargs["to"] == ["ops@example.com"]
    assert "[Airflow FAILED] bronze_ingestion.submit_oracle_bronze" in kwargs["subject"]
    assert "manual__2026-12-01" in kwargs["html_content"]
    assert "Attempt:</b> 2" in kwargs["html_content"]
    assert "http://airflow.example:8080/log" in kwargs["html_content"]


def test_task_failure_telegram_alert(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "mock_bot_token_123")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100123456789")

    mock_urlopen = MagicMock()
    mock_response = MagicMock()
    mock_response.status = 200
    mock_urlopen.return_value.__enter__.return_value = mock_response

    with patch("urllib.request.urlopen", mock_urlopen):
        success = alerting.send_to_telegram("<b>Test alert</b>")
        assert success is True
        assert mock_urlopen.called
        req = mock_urlopen.call_args[0][0]
        assert "api.telegram.org/botmock_bot_token_123/sendMessage" in req.full_url


def test_task_failure_slack_alert(monkeypatch):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T00/B00/X00")

    mock_urlopen = MagicMock()
    mock_response = MagicMock()
    mock_response.status = 200
    mock_urlopen.return_value.__enter__.return_value = mock_response

    with patch("urllib.request.urlopen", mock_urlopen):
        success = alerting.send_to_slack("*Test slack alert*")
        assert success is True
        assert mock_urlopen.called
        req = mock_urlopen.call_args[0][0]
        assert "hooks.slack.com" in req.full_url


def test_sla_miss_alert(monkeypatch):
    mock_send_email = Mock()
    monkeypatch.setattr(alerting, "get_email_recipients", lambda: ["lead@example.com"])
    monkeypatch.setattr(alerting, "send_email", mock_send_email)

    dag = SimpleNamespace(dag_id="silver_transformation")
    sla = SimpleNamespace(task_id="silver_sales", execution_date=datetime(2026, 12, 1, 8, 0))
    blocking_ti = SimpleNamespace(task_id="silver_customers")

    alerting.notify_sla_miss(
        dag=dag,
        task_list="silver_sales",
        blocking_task_list="silver_customers",
        slas=[sla],
        blocking_tis=[blocking_ti],
    )

    assert mock_send_email.called
    kwargs = mock_send_email.call_args.kwargs
    assert kwargs["subject"] == "[Airflow SLA MISSED] silver_transformation"
    assert "silver_sales" in kwargs["html_content"]
    assert "silver_customers" in kwargs["html_content"]
