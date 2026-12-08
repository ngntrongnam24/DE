"""lakehouse.gold.fact_sales: grain 1 dòng hàng, incremental theo silver.sales._silver_updated_at.

Giá: lấy đơn giá / giá vốn của phiên bản sản phẩm đang dùng vào NGÀY ĐẶT HÀNG (lịch sử SCD2 của silver.products),
không phải giá hiện tại. Vd p1 giá 80 tới 01/01/2021 rồi lên 100: đơn 15/01/2020 tính 80, đơn 01/02/2021 tính 100.

BR-05: giá chỉ chụp 1 lần lúc dòng được nạp lần đầu. Khi dòng thay đổi ở Silver (quantity, is_deleted...),
MERGE cập nhật mọi cột trừ giá đã chụp; measure tính lại = quantity mới x giá đã chụp.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from common.watermark import get_table_max
from serving.gold_runner import BaseGold
from serving.tables.dim_date import date_key


def _money(expr: Column) -> Column:
    return expr.cast("decimal(18,2)")


class FactSales(BaseGold):
    preserve_on_update = ("unit_price_usd", "unit_cost_usd", "price_snapshot_at")
    update_exprs = {
        "gross_revenue_usd": "CAST(source.quantity * target.unit_price_usd AS DECIMAL(18,2))",
        "total_cost_usd": "CAST(source.quantity * target.unit_cost_usd AS DECIMAL(18,2))",
        "gross_profit_usd": "CAST(source.quantity * (target.unit_price_usd - target.unit_cost_usd) AS DECIMAL(18,2))",
    }

    def build(self, record: TableRunRecord) -> DataFrame | None:
        # 1. Phần mới của silver.sales (sau mốc đã nạp vào Gold)
        wm_col = self.cfg["watermark_column"]
        last = get_table_max(self.spark, self.target, wm_col)
        sales = self.read("silver.sales")
        if last is not None:
            sales = sales.filter(F.col(wm_col) > F.lit(last))

        # Chỉ đọc cột watermark để đếm, trước khi tính đầy đủ
        stats = sales.agg(F.count("*").alias("n"), F.max(wm_col).alias("wm")).first()
        record.rows_read = stats["n"]
        record.set_watermarks(last, stats["wm"] if stats["n"] else last)
        if stats["n"] == 0:
            return None

        # 2. Gắn giá theo ngày đặt hàng. Left join: thiếu giá thì ghi lỗi NOT NULL thay vì mất dòng
        prices = F.broadcast(self._price_history())
        on_order_date = (
            (sales["product_id"] == prices["product_id"])
            & ((F.col("order_date") >= F.col("price_from")) | F.col("is_first_version"))
            & (F.col("price_to").isNull() | (F.col("order_date") < F.col("price_to")))
        )
        sales = sales.join(prices, on_order_date, "left").drop(prices["product_id"])

        # 3. Tính measure, khóa ngày
        qty, price, cost = F.col("quantity"), F.col("unit_price_usd"), F.col("unit_cost_usd")
        return sales.select(
            "sales_line_id", "order_id", "order_number", "line_item",
            date_key("order_date").alias("order_date_key"), "order_date",
            date_key("effective_delivery_date").alias("delivery_date_key"), "delivery_date", "effective_delivery_date",
            "customer_id", "customer_code", "store_id", "store_code", "product_id", "product_code",
            "sales_channel", "delivery_status", "quantity",
            "unit_price_usd", "unit_cost_usd",
            _money(qty * price).alias("gross_revenue_usd"),
            _money(qty * cost).alias("total_cost_usd"),
            _money(qty * (price - cost)).alias("gross_profit_usd"),
            "delivery_days",
            F.current_timestamp().alias("price_snapshot_at"),
            "is_deleted", "_source_system", "_silver_updated_at",
        )

    def _price_history(self) -> DataFrame:
        """Mỗi phiên bản giá của sản phẩm thành 1 khoảng ngày [price_from, price_to).

        Vd p1 có 2 phiên bản trong silver.products:
            unit_price_usd  valid_from        valid_to          ->  price_from  price_to    is_first_version
            80              2019-01-01 08:00  2021-01-01 10:00      2019-01-01  2021-01-01  true
            100             2021-01-01 10:00  NULL                  2021-01-01  NULL        false

        - So theo ngày: giá đổi nhiều lần trong 1 ngày thì đơn của ngày đó lấy giá cuối ngày.
        - Đơn đặt trước phiên bản đầu tiên (Silver chưa có lịch sử giá xa như vậy) lấy giá của phiên bản đầu tiên.
        """
        first_to_last = Window.partitionBy("product_id").orderBy("valid_from")
        return self.read("silver.products").select(
            "product_id", "unit_price_usd", "unit_cost_usd",
            F.to_date("valid_from").alias("price_from"),
            F.to_date("valid_to").alias("price_to"),
            (F.row_number().over(first_to_last) == 1).alias("is_first_version"),
        )
