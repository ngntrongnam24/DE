import importlib
from pathlib import Path

import yaml

from common.logger import get_logger

logger = get_logger(__name__)


def load_yaml(path: str | Path) -> dict:
    #Đọc file yaml trong folder src/config
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def load_table_configs(path: str | Path) -> list[dict]:
    #Đọc danh sách cấu hình bảng từ yaml
    raw = load_yaml(path)
    defaults = raw.get("defaults", {})

    configs = []
    for table in raw.get("tables", []):
        if not table.get("enabled", True):
            logger.info(f"Bỏ qua bảng '{table.get('name')}' (enabled=False)")
            continue

        configs.append({**defaults, **table})

    return configs


def load_job_class(cfg: dict) -> type:
    """Nạp class xử lý bảng theo khóa job_class trong yaml, vd transform.tables.sales.SalesSilver."""
    path = cfg.get("job_class")
    if not path:
        raise KeyError(f"Bảng '{cfg.get('name')}' thiếu job_class trong file cấu hình")
    module_name, _, class_name = path.rpartition(".")
    return getattr(importlib.import_module(module_name), class_name)
