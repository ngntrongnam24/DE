"""Re-export callbacks from common.alerting for backwards compatibility with test DAGs."""

import sys
from pathlib import Path

# Thêm src vào sys.path nếu chưa có
_SRC_DIR = Path(__file__).resolve().parents[3] / "src"
if _SRC_DIR.is_dir() and str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from common.alerting import (
    RECIPIENTS_VARIABLE,
    SMTP_CONN_ID,
    get_email_recipients,
    notify_sla_miss,
    notify_task_failure,
    send_to_email,
    send_to_slack,
    send_to_telegram,
)

# Alias cho unit test cũ tương thích
_recipients = get_email_recipients
