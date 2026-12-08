"""Tạo bảng Iceberg từ file DDL: src/sql/ddl/<layer>/<tên bảng>.sql (Bronze: <entity>.sql).

Thêm bảng mới = thêm 1 file .sql, không phải sửa code. Trong file dùng `{table}` thay cho tên đầy đủ
<catalog>.<namespace>.<bảng>, để test / môi trường khác đổi được catalog, namespace.

TBLPROPERTIES trong file được đồng bộ mỗi lần chạy (chỉ ALTER khi khác), nên sửa thuộc tính trong file
cũng áp dụng cho bảng đã tạo trước đó. Đổi cột của bảng đã có thì vẫn phải ALTER TABLE bằng tay.
"""

import re
from pathlib import Path

from pyspark.sql import SparkSession

from common.logger import get_logger

DDL_DIR = Path(__file__).resolve().parents[1] / "sql" / "ddl"

logger = get_logger(__name__)


def ensure_table(spark: SparkSession, layer: str, table_name: str, catalog: str, namespace: str,
                 ddl_name: str | None = None) -> str:
    """Tạo bảng nếu chưa có rồi đồng bộ TBLPROPERTIES. layer = thư mục con trong src/sql/ddl (bronze, silver, ...).
    ddl_name: tên file DDL nếu khác tên bảng, vd test tạo bảng mẫu ddl_customers từ bronze/customers.sql."""
    full_table = f"{catalog}.{namespace}.{table_name}"
    ddl = load_ddl(layer, ddl_name or table_name).format(table=full_table)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(ddl)
    _sync_properties(spark, full_table, _tbl_properties(ddl))
    return full_table


def require_columns(spark: SparkSession, full_table: str, columns: list[str], config_file: str) -> None:
    """Kiểm tra các cột được nhắc trong file yaml có thật trong bảng (tức là có trong file DDL).
    Sai thì báo lỗi ngay, không để tới lúc MERGE mới hỏng."""
    existing = set(spark.table(full_table).columns)
    missing = [c for c in dict.fromkeys(columns) if c not in existing]
    if missing:
        raise ValueError(f"{full_table} không có cột {missing} được khai báo trong {config_file}: sửa file DDL hoặc yaml")


def load_ddl(layer: str, table_name: str) -> str:
    path = DDL_DIR / layer / f"{table_name}.sql"
    if not path.exists():
        raise FileNotFoundError(f"Chưa có DDL cho bảng {layer}.{table_name}: tạo file {path}")
    return path.read_text(encoding="utf-8")


def _tbl_properties(ddl: str) -> dict[str, str]:
    # Lấy các cặp 'key' = 'value' sau chữ TBLPROPERTIES (luôn là mệnh đề cuối của DDL)
    _, _, tail = ddl.partition("TBLPROPERTIES")
    return dict(re.findall(r"'([^']+)'\s*=\s*'([^']*)'", tail))


def _sync_properties(spark: SparkSession, full_table: str, props: dict[str, str]) -> None:
    current = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {full_table}").collect()}
    changed = {k: v for k, v in props.items() if current.get(k) != v}
    if changed:
        pairs = ", ".join(f"'{k}' = '{v}'" for k, v in changed.items())
        spark.sql(f"ALTER TABLE {full_table} SET TBLPROPERTIES ({pairs})")
        logger.info(f"Cập nhật TBLPROPERTIES {full_table}: {changed}")
