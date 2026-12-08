"""Bộ luật chất lượng dữ liệu (DQ). Danh sách mã luật nằm ở config/dq_rules.yaml.

- Luật từng dòng (scope: row, DQ-01 .. DQ-05): mỗi bảng Silver tự khai báo trong transform/tables/*.py;
  dòng đúng đi tiếp, dòng lỗi vào Quarantine.
- Luật cả bảng (scope: table, DQ-06 .. DQ-08): chạy trong transform/silver_runner.py / serving/gold_runner.py sau khi ghi.

Mỗi luật (Rule) có điều kiện `fail_when`: TRUE = dòng vi phạm, FALSE hoặc NULL = không vi phạm.
"""

from dataclasses import dataclass
from functools import cache
from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.config_loader import load_yaml

RULES_PATH = Path(__file__).resolve().parents[1] / "config" / "dq_rules.yaml"


@cache
def dq_codes() -> dict[str, dict]:
    """Danh sách mã luật trong config/dq_rules.yaml, vd {"DQ-01": {"name": "Completeness", "scope": "row", ...}}."""
    return load_yaml(RULES_PATH)["codes"]


def _code_info(code: str, scope: str) -> dict:
    """Thông tin một mã luật; báo lỗi nếu mã không có trong dq_rules.yaml hoặc dùng sai loại."""
    info = dq_codes().get(code)
    if info is None:
        raise ValueError(f"Mã {code} không có trong {RULES_PATH.name}")
    if info["scope"] != scope:
        raise ValueError(f"Mã {code} là luật scope '{info['scope']}', không dùng được cho scope '{scope}'")
    return info


def table_check(code: str, layer: str) -> tuple[str, str]:
    """Tên kiểm tra và tên chỉ số của một luật cả bảng, vd ("DQ-06", "gold") -> ("duplicate_pk_in_target", "duplicate_keys")."""
    info = _code_info(code, "table")
    check = info["check"]
    if isinstance(check, dict):  # mỗi tầng một tên, vd DQ-08
        check = check[layer]
    return check, info["metric"]


@dataclass(frozen=True)
class Rule:
    code: str          # mã luật từng dòng (DQ-01 .. DQ-05), vd DQ-02
    reason: str        # lý do, vd quantity <= 0
    fail_when: Column  # điều kiện vi phạm

    def __post_init__(self):
        _code_info(self.code, "row")


def not_null(*cols: str) -> list[Rule]:
    """DQ-01: tạo luật "không được trống" cho từng cột."""
    return [Rule("DQ-01", f"{c} is null", F.col(c).isNull()) for c in cols]


def tag_raw(df: DataFrame, natural_keys: list[str], source_table: str) -> DataFrame:
    """Giữ lại mã và dòng gốc của Bronze (dạng JSON), vì bước chuẩn hóa sau đó sẽ đổi tên và đổi giá trị cột."""
    return df.withColumns({
        "_natural_key": F.to_json(F.struct(*natural_keys)),
        "_raw_payload": F.to_json(F.struct(*df.columns), {"ignoreNullFields": "false"}),
        "_source_table": F.lit(source_table),
    })


def split_by_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Tách thành (dòng đúng, dòng lỗi). Một dòng có thể vi phạm nhiều luật."""
    checks = [
        F.when(r.fail_when, F.struct(F.lit(r.code).alias("code"), F.lit(r.reason).alias("reason")))
        for r in rules
    ]
    # _errors = danh sách luật mà dòng vi phạm, rỗng = dòng đúng
    checked = df.withColumn("_errors", F.filter(F.array(*checks), lambda error: error.isNotNull()))
    has_error = F.size("_errors") > 0

    valid = checked.filter(~has_error).drop("_errors")
    rejects = checked.filter(has_error).select(
        F.sha2(F.concat_ws("|", "_source_table", "_raw_payload"), 256).alias("_quarantine_id"),
        F.col("_source_table").alias("source_table"),
        "_source_system",
        "_source_file",
        F.col("_natural_key").alias("_source_key"),
        F.array_join(F.array_distinct("_errors.code"), ",").alias("_error_code"),
        F.array_join(F.transform("_errors", lambda e: F.concat_ws(": ", e.code, e.reason)), "; ").alias("_error_reason"),
        "_raw_payload",
        F.lit("PENDING").alias("_retry_status"),  # chưa có cơ chế xử lý lại dòng lỗi
        "_ingested_at",
        "_batch_code",
        "_batch_id",
    )
    return valid, rejects
