"""lakehouse.gold.dim_stores: bản hiện tại của silver.stores + cờ is_online, tuổi cửa hàng, F16."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from serving.gold_runner import BaseGold

DEFAULT_OPEN_DATE = "2010-01-01"  # F16: nghi là giá trị mặc định khi thiếu ngày khai trương


class DimStores(BaseGold):
    def build(self, rec: TableRunRecord) -> DataFrame:
        is_online = F.col("store_type") == "ONLINE"
        age_years = (F.datediff(F.current_date(), "open_date") / 365.25).cast("decimal(5,2)")
        return self.read_current("silver.stores").select(
            "store_id", "store_code", "store_name", "store_type",
            is_online.alias("is_online"),
            "country", "state", "square_meters", "store_size_tier", "open_date",
            F.when(~is_online, age_years).alias("store_age_years"),
            F.coalesce(F.col("open_date") == F.lit(DEFAULT_OPEN_DATE).cast("date"), F.lit(False)).alias("is_default_open_date"),
            "is_deleted", "_source_system",
        )
