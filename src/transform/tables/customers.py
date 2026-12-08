"""Bronze customers (oracle + csv) -> lakehouse.silver.customers."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.dq import Rule, not_null
from transform.silver_runner import BaseSilver

# F04: độ dài chuẩn mã bưu chính để LPAD số 0 đầu bị mất
ZIP_LENGTH = {"United States": 5, "Germany": 5, "France": 5, "Italy": 5, "Australia": 4}


def _trim(col: str):
    """TRIM và đổi chuỗi rỗng thành NULL."""
    return F.nullif(F.trim(F.col(col)), F.lit(""))


class CustomersSilver(BaseSilver):
    @property
    def rules(self) -> list[Rule]:
        return not_null("customer_code", "name")

    def transform(self, df: DataFrame) -> DataFrame:
        gender = F.initcap(_trim("gender"))
        country = _trim("country")
        zip_code = _trim("zip_code")
        zip_padded = F.coalesce(*[F.when(country == c, F.lpad(zip_code, n, "0")) for c, n in ZIP_LENGTH.items()])
        state_code = F.upper(_trim("state_code"))

        return df.withColumns({
            "customer_code": F.col("customer_key").cast("int"),
            "customer_id": F.sha2(F.concat_ws("|", "_source_system", F.col("customer_key").cast("string")), 256),
            "gender": F.when(gender.isin("Male", "Female"), gender).otherwise("Unknown"),         # BR-14
            "name": _trim("name"),
            "city": F.initcap(_trim("city")),                                                     # F07
            "state_code": F.when(state_code.isNull() & (_trim("state") == "Napoli"), "NA")         # F05
                           .otherwise(state_code),
            "state": _trim("state"),
            "zip_code": F.coalesce(F.when(zip_code.rlike("^[0-9]+$"), zip_padded), zip_code),    # F04
            "country": country,
            "continent": _trim("continent"),
            "is_deleted": F.coalesce(F.col("is_deleted"), F.lit(False)),
        })
