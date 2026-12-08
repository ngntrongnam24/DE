"""Cấu hình log dùng chung cho pipeline.

Mỗi dòng log có dạng:
    [2026-12-05 08:00:00] [INFO] [silver_runner] [batch=manual__2026-12-05] Nội dung

`batch` là mã lần chạy (Airflow run_id). Job gán sau khi biết mã: logger.extra["batch_id"] = ctx.batch_code
"""

import logging
import sys


def get_logger(name: str) -> logging.LoggerAdapter:
    base_logger = logging.getLogger(name)
    base_logger.setLevel(logging.INFO)
    base_logger.propagate = False

    # Chỉ gắn handler 1 lần để tránh lặp log khi gọi lại cùng tên
    if not base_logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(
            fmt="[%(asctime)s] [%(levelname)s] [%(name)s] [batch=%(batch_id)s] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        base_logger.addHandler(handler)

    return logging.LoggerAdapter(base_logger, {"batch_id": "-"})
