"""Bronze products (oracle + csv) -> lakehouse.silver.products."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.dq import Rule, not_null
from transform.silver_runner import BaseSilver


class ProductsSilver(BaseSilver):
    @property
    def rules(self) -> list[Rule]:
        return [
            *not_null("product_code", "product_name", "unit_cost_usd", "unit_price_usd",
                      "subcategory_key", "subcategory", "category_key", "category"),
            Rule("DQ-02", "unit_price_usd <= 0", F.col("unit_price_usd") <= 0),                     # BR-06
            Rule("DQ-02", "unit_cost_usd < 0", F.col("unit_cost_usd") < 0),
            Rule("DQ-03", "unit_cost_usd > unit_price_usd", F.col("unit_cost_usd") > F.col("unit_price_usd")),
        ]

    def transform(self, df: DataFrame) -> DataFrame:
        cost = F.col("unit_cost_usd").cast("decimal(18,2)")
        price = F.col("unit_price_usd").cast("decimal(18,2)")
        margin = (price - cost).cast("decimal(18,2)")

        return df.withColumns({
            "product_id": F.sha2(F.concat_ws("|", "_source_system", F.col("product_key").cast("string")), 256),
            "product_code": F.col("product_key").cast("int"),
            "product_name": F.trim("product_name"),
            "brand": F.trim("brand"),
            "color": F.trim("color"),
            "unit_cost_usd": cost,
            "unit_price_usd": price,
            "unit_margin_usd": margin,
            "margin_pct": F.when(price > 0, margin / price).cast("decimal(7,4)"),               # price <= 0 bị DQ-02 chặn
            "price_tier": F.when(price < 50, "BUDGET")                                          # BR-11
                           .when(price < 500, "MID_RANGE")
                           .when(price >= 500, "PREMIUM"),
            "subcategory_key": F.col("subcategory_key").cast("int"),
            "subcategory": F.trim("subcategory"),
            "category_key": F.col("category_key").cast("int"),
            "category": F.trim("category"),
            "is_deleted": F.coalesce(F.col("is_deleted"), F.lit(False)),
        })
