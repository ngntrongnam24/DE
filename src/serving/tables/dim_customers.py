"""lakehouse.gold.dim_customers: SCD1 từ silver.customers + tuổi / nhóm tuổi (BR-13) và phân khúc (BR-12).

Phân khúc tính trên fact_sales (bỏ dòng is_deleted), so trong cùng _source_system vì 2 nguồn là 2 tập khách khác nhau:
  REGISTERED_ONLY  chưa có đơn
  VIP              top `vip_top_pct` doanh thu trọn đời trong số khách đã mua (ưu tiên trước ONE_TIME / REPEAT)
  ONE_TIME         đúng 1 đơn
  REPEAT           từ 2 đơn
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from serving.gold_runner import BaseGold

# (tuổi tối đa không bao gồm, nhãn) — tuổi >= 65 là "65+", không có ngày sinh là "Unknown"
AGE_BANDS = [(25, "<25"), (35, "25-34"), (45, "35-44"), (55, "45-54"), (65, "55-64")]


class DimCustomers(BaseGold):
    def build(self, rec: TableRunRecord) -> DataFrame:
        buyers = (
            self.read("gold.fact_sales")
            .filter(~F.col("is_deleted"))
            .groupBy("customer_id", "_source_system")
            .agg(F.countDistinct("order_id").alias("_orders"), F.sum("gross_revenue_usd").alias("_ltv"))
            .withColumn("_ltv_rank", F.percent_rank().over(
                Window.partitionBy("_source_system").orderBy(F.col("_ltv").desc())))
            .drop("_source_system")
        )

        age = F.floor(F.months_between(F.current_date(), "birthday") / 12).cast("int")
        age_group = F.when(age.isNull(), "Unknown")
        for upper, label in AGE_BANDS:
            age_group = age_group.when(age < upper, label)

        orders = F.col("_orders")
        segment = (F.when(orders.isNull(), "REGISTERED_ONLY")
                    .when(F.col("_ltv_rank") < self.cfg["vip_top_pct"], "VIP")
                    .when(orders == 1, "ONE_TIME")
                    .otherwise("REPEAT"))

        return self.read_current("silver.customers").join(buyers, "customer_id", "left").select(
            "customer_id", "customer_code", "gender", "name", "city", "state_code", "state", "zip_code",
            "country", "continent", "birthday",
            age.alias("age"),
            age_group.otherwise("65+").alias("age_group"),
            segment.alias("customer_segment"),
            "is_deleted", "_source_system",
        )
