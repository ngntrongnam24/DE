"""lakehouse.gold.dim_products: SCD1 từ silver.products, giữ đủ SKU kể cả chưa bán / đã xóa mềm."""

from pyspark.sql import DataFrame

from common.run_audit import TableRunRecord
from serving.gold_runner import BaseGold


class DimProducts(BaseGold):
    def build(self, rec: TableRunRecord) -> DataFrame:
        return self.read_current("silver.products").select(
            "product_id", "product_code", "product_name", "brand", "color",
            "unit_cost_usd", "unit_price_usd", "unit_margin_usd", "margin_pct", "price_tier",
            "subcategory_key", "subcategory", "category_key", "category",
            "is_deleted", "_source_system",
        )
