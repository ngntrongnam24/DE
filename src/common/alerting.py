"""DataOps Alerting & Observability Module for Apache Airflow.

Hỗ trợ gửi cảnh báo đa kênh (Email, Telegram, Slack) khi:
- on_failure_callback: Task gặp lỗi terminal (đã retry hết số lần cho phép).
- sla_miss_callback: Task hoặc DAG chạy vượt quá thời hạn SLA cam kết.

Cấu hình có thể lấy từ Airflow Variable hoặc biến môi trường (.env):
- Email: Variable `dataops_alert_recipients` = ["email1@example.com"]
- Telegram: Variable `telegram_bot_token` / ENV `TELEGRAM_BOT_TOKEN`, Variable `telegram_chat_id` / ENV `TELEGRAM_CHAT_ID`
- Slack: Variable `slack_webhook_url` / ENV `SLACK_WEBHOOK_URL`
"""

import json
import logging
import os
import urllib.error
import urllib.parse
import urllib.request
from html import escape
from typing import Any

from airflow.models import Variable
from airflow.utils.email import send_email

logger = logging.getLogger("dataops.alerting")

RECIPIENTS_VARIABLE = "dataops_alert_recipients"
SMTP_CONN_ID = "smtp_default"
TELEGRAM_TOKEN_VAR = "telegram_bot_token"
TELEGRAM_CHAT_ID_VAR = "telegram_chat_id"
SLACK_WEBHOOK_VAR = "slack_webhook_url"


def _get_config(var_name: str, env_name: str | None = None, deserialize_json: bool = False) -> Any:
    """Lấy cấu hình ưu tiên từ Airflow Variable, nếu không có thì fallback sang os.environ."""
    try:
        val = Variable.get(var_name, default_var=None, deserialize_json=deserialize_json)
        if val is not None:
            return val
    except Exception:
        pass
    if env_name:
        env_val = os.environ.get(env_name)
        if env_val:
            if deserialize_json:
                try:
                    return json.loads(env_val)
                except Exception:
                    return None
            return env_val
    return None


def get_email_recipients() -> list[str]:
    """Lấy danh sách email nhận cảnh báo."""
    recipients = _get_config(RECIPIENTS_VARIABLE, "DATAOPS_ALERT_RECIPIENTS", deserialize_json=True)
    if not recipients or not isinstance(recipients, list):
        return []
    return [r.strip() for r in recipients if isinstance(r, str) and r.strip()]


def send_to_email(subject: str, html_content: str) -> bool:
    """Gửi cảnh báo qua Email dùng cấu hình SMTP của Airflow."""
    recipients = get_email_recipients()
    if not recipients:
        return False
    try:
        send_email(
            to=recipients,
            subject=subject,
            html_content=html_content,
            conn_id=SMTP_CONN_ID,
        )
        return True
    except Exception as exc:
        logger.warning(f"Không thể gửi email alert: {exc}")
        return False


def send_to_telegram(text: str) -> bool:
    """Gửi cảnh báo qua Telegram Bot API (hỗ trợ parse_mode='HTML')."""
    token = _get_config(TELEGRAM_TOKEN_VAR, "TELEGRAM_BOT_TOKEN")
    chat_id = _get_config(TELEGRAM_CHAT_ID_VAR, "TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return response.status == 200
    except Exception as exc:
        logger.warning(f"Không thể gửi Telegram alert: {exc}")
        return False


def send_to_slack(text: str) -> bool:
    """Gửi cảnh báo qua Slack Incoming Webhook."""
    webhook_url = _get_config(SLACK_WEBHOOK_VAR, "SLACK_WEBHOOK_URL")
    if not webhook_url:
        return False

    payload = {"text": text}
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(webhook_url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return response.status == 200
    except Exception as exc:
        logger.warning(f"Không thể gửi Slack alert: {exc}")
        return False


def dispatch_alerts(subject: str, html_body: str, plain_body: str) -> dict[str, bool]:
    """Phát tán cảnh báo đến tất cả các kênh đã được cấu hình."""
    results = {}
    # 1. Email
    results["email"] = send_to_email(subject, html_body)
    # 2. Telegram
    telegram_msg = f"<b>{escape(subject)}</b>\n\n{plain_body}"
    results["telegram"] = send_to_telegram(telegram_msg)
    # 3. Slack
    slack_msg = f"*{subject}*\n```{plain_body}```"
    results["slack"] = send_to_slack(slack_msg)
    return results


def notify_task_failure(context: dict[str, Any]) -> None:
    """Callback gọi khi một Task Instance thất bại hoàn toàn (sau khi đã thử lại hết retries)."""
    task_instance = context.get("ti") or context.get("task_instance")
    dag_run = context.get("dag_run")
    if task_instance is None or dag_run is None:
        raise ValueError("Task failure callback context must contain 'ti' and 'dag_run'")

    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    run_id = dag_run.run_id
    try_number = getattr(task_instance, "try_number", 1)
    exception = context.get("exception")
    exception_type = type(exception).__name__ if exception is not None else "Unknown"
    log_url = getattr(task_instance, "log_url", "")

    subject = f"[Airflow FAILED] {dag_id}.{task_id}"

    log_link_html = f'<p><a href="{escape(log_url, quote=True)}">Open Task Log</a></p>' if log_url else ""
    html_content = (
        "<h3>🚨 Airflow Task Failed</h3>"
        f"<p><b>DAG:</b> {escape(str(dag_id))}</p>"
        f"<p><b>Task:</b> {escape(str(task_id))}</p>"
        f"<p><b>Run ID:</b> {escape(str(run_id))}</p>"
        f"<p><b>Attempt:</b> {escape(str(try_number))}</p>"
        f"<p><b>Error Type:</b> {escape(exception_type)}</p>"
        f"{log_link_html}"
    )

    plain_content = (
        f"• DAG: {dag_id}\n"
        f"• Task: {task_id}\n"
        f"• Run ID: {run_id}\n"
        f"• Attempt: {try_number}\n"
        f"• Error Type: {exception_type}\n"
        f"• Log URL: {log_url or 'N/A'}"
    )

    dispatch_alerts(subject, html_content, plain_content)


def notify_sla_miss(
    dag: Any,
    task_list: Any,
    blocking_task_list: Any,
    slas: list[Any],
    blocking_tis: list[Any],
) -> None:
    """Callback gọi khi task hoặc DAG chạy vượt quá thời hạn SLA cam kết."""
    if not slas:
        return

    dag_id = getattr(dag, "dag_id", str(dag))
    missed = sorted({f"{sla.task_id} (deadline: {sla.execution_date})" for sla in slas})
    blockers = sorted({ti.task_id for ti in blocking_tis}) if blocking_tis else []

    missed_html = "".join(f"<li>{escape(item)}</li>" for item in missed)
    blockers_html = "".join(f"<li>{escape(item)}</li>" for item in blockers) or "<li>None reported</li>"

    subject = f"[Airflow SLA MISSED] {dag_id}"
    html_content = (
        "<h3>⚠️ Airflow Task SLA Missed</h3>"
        f"<p><b>DAG:</b> {escape(str(dag_id))}</p>"
        f"<p><b>Tasks past SLA:</b></p><ul>{missed_html}</ul>"
        f"<p><b>Blocking Tasks:</b></p><ul>{blockers_html}</ul>"
    )

    plain_content = (
        f"• DAG: {dag_id}\n"
        f"• Tasks past SLA:\n  - " + "\n  - ".join(missed) + "\n"
        f"• Blocking tasks: " + (", ".join(blockers) if blockers else "None")
    )

    dispatch_alerts(subject, html_content, plain_content)
