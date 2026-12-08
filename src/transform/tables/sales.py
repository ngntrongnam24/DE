"""Bronze sales (oracle + csv) -> lakehouse.silver.sales (chạy sau customers, stores, products)."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.dq import Rule, not_null
from transform.silver_runner import BaseSilver
from transform.tables.stores import ONLINE_STORE_CODE, store_id_expr

# (tiền tố cột, bảng master Silver) dùng cho tra FK
MASTERS = [("customer", "customers"), ("store", "stores"), ("product", "products")]
SCD2_MASTERS = {"customers", "stores", "products"}  # 1 mã có nhiều phiên bản -> chỉ tra trên dòng is_current


def _hash(*cols) -> Column:
    return F.sha2(F.concat_ws("|", *cols), 256)


class SalesSilver(BaseSilver):
    @property
    def rules(self) -> list[Rule]:
        return [
            *not_null("order_number", "line_item", "order_date", "quantity",
                      "customer_code", "store_code", "product_code"),
            Rule("DQ-02", "quantity <= 0", F.col("quantity") <= 0),
            *[Rule("DQ-05", f"{p}_code not found in silver.{d}",
                   F.col(f"{p}_id").isNull() & F.col(f"{p}_code").isNotNull())
              for p, d in MASTERS],
        ]

    def transform(self, df: DataFrame) -> DataFrame:
        src = F.col("_source_system")
        order_no = F.trim("order_number")
        store_code = F.col("store_key").cast("int")
        online = store_code == ONLINE_STORE_CODE
        order_date, delivery = F.col("order_date"), F.col("delivery_date")
        effective = F.when(online, delivery).otherwise(order_date)

        df = df.withColumns({
            "sales_line_id": _hash(src, order_no, F.col("line_item").cast("string")),
            "order_id": _hash(src, order_no),
            "order_number": order_no,
            "line_item": F.col("line_item").cast("int"),
            "sales_channel": F.when(online, "ONLINE").otherwise("IN_STORE"),
            "effective_delivery_date": effective,
            "delivery_days": F.datediff(effective, order_date),
            "delivery_status": F.when(~online, "IN_STORE_PICKUP")
                                .when(delivery.isNotNull(), "DELIVERED")
                                .otherwise("PENDING"),
            "customer_code": F.col("customer_key").cast("int"),
            "store_code": store_code,
            "product_code": F.col("product_key").cast("int"),
            "quantity": F.col("quantity").cast("int"),
            "is_deleted": F.coalesce(F.col("is_deleted"), F.lit(False)),
            # id ứng viên: tính theo đúng công thức của bảng master, sau đó kiểm tra tồn tại
            "_cand_customer_id": _hash(src, F.col("customer_key").cast("string")),
            "_cand_store_id": store_id_expr(),
            "_cand_product_id": _hash(src, F.col("product_key").cast("string")),
        })

        # DQ-05: id chỉ được gán khi tồn tại ở bảng master Silver, không có -> NULL -> quarantine
        ns = f"{self.cfg['catalog']}.{self.cfg['target_space']}"
        for prefix, master in MASTERS:
            id_col = f"{prefix}_id"
            ids = self.spark.table(f"{ns}.{master}")
            if master in SCD2_MASTERS:
                ids = ids.filter("is_current")
            ids = ids.select(F.col(id_col).alias(f"_ref_{id_col}"))
            if master != "customers":  # stores/products nhỏ -> broadcast
                ids = F.broadcast(ids)
            df = (df.join(ids, F.col(f"_cand_{id_col}") == F.col(f"_ref_{id_col}"), "left")
                    .withColumnRenamed(f"_ref_{id_col}", id_col)
                    .drop(f"_cand_{id_col}"))
        return df
