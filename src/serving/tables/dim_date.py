"""lakehouse.gold.dim_date: lịch liên tục, phủ trọn năm từ MIN(open_date, order_date) tới MAX(order_date) + 2 năm."""

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from serving.gold_runner import BaseGold

YEARS_AHEAD = 2


def date_key(col: str | Column) -> Column:
    """Khóa ngày dạng YYYYMMDD (INT); fact_sales dùng cùng hàm để FK khớp dim_date."""
    return F.date_format(col, "yyyyMMdd").cast("int")


class DimDate(BaseGold):
    def build(self, rec: TableRunRecord) -> DataFrame | None:
        # MIN/MAX không filter -> Iceberg trả từ metadata
        sales = self.read("silver.sales").agg(F.min("order_date").alias("lo"), F.max("order_date").alias("hi")).first()
        stores = self.read_current("silver.stores").agg(F.min("open_date").alias("lo")).first()
        lows = [d for d in (sales["lo"], stores["lo"]) if d is not None]
        if not lows or sales["hi"] is None:
            return None

        start, end = date(min(lows).year, 1, 1), date(sales["hi"].year + YEARS_AHEAD, 12, 31)
        d = F.col("full_date")
        return (
            self.spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS full_date")
            .select(
                date_key(d).alias("date_key"),
                d,
                F.year(d).alias("year"),
                F.quarter(d).alias("quarter"),
                F.format_string("%d-Q%d", F.year(d), F.quarter(d)).alias("year_quarter"),
                F.month(d).alias("month"),
                F.date_format(d, "MMMM").alias("month_name"),
                F.date_format(d, "yyyy-MM").alias("year_month"),
                F.weekofyear(d).alias("week_of_year"),
                F.dayofmonth(d).alias("day_of_month"),
                F.dayofweek(d).alias("day_of_week"),
                F.date_format(d, "EEEE").alias("day_name"),
                F.dayofweek(d).isin(1, 7).alias("is_weekend"),
                (F.dayofmonth(d) == 1).alias("is_month_start"),
                (d == F.last_day(d)).alias("is_month_end"),
            )
        )
