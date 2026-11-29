"""Bronze stores_db + stores_csv -> lakehouse.silver.stores."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common.dq import Rule, not_null
from transform.base_silver import BaseSilver

ONLINE_STORE_CODE = 0


def store_id_expr(source_col: str = "_source_system", key_col: str = "store_key") -> Column:
    """Surrogate key cửa hàng; store 0 (Online) dùng chung 1 id cho mọi nguồn. Sales dùng lại hàm này."""
    key = F.col(key_col).cast("int")
    return F.when(key == ONLINE_STORE_CODE, F.sha2(F.lit("ONLINE"), 256)).otherwise(
        F.sha2(F.concat_ws("|", F.col(source_col), key.cast("string")), 256)
    )


class StoresSilver(BaseSilver):
    @property
    def rules(self) -> list[Rule]:
        return [
            *not_null("DQ-01", "store_code", "country", "state"),
            Rule("DQ-06", "in-store square_meters null or <= 0",
                 (F.col("store_type") == "IN_STORE") & F.coalesce(F.col("square_meters") <= 0, F.lit(True))),
            Rule("DQ-06", "open_date > current_date", F.col("open_date") > F.current_date()),
        ]

    def transform(self, df: DataFrame) -> DataFrame:
        code = F.col("store_key").cast("int")
        country, state = F.trim("country"), F.trim("state")
        is_online = (code == ONLINE_STORE_CODE) | (country == "Online")                    # BR-03 / F09
        sqm = F.when(is_online, F.lit(0)).otherwise(F.col("square_meters")).cast("decimal(10,2)")  # BR-09

        df = df.withColumns({
            "store_id": store_id_expr(),
            "store_code": code,
            "store_type": F.when(is_online, "ONLINE").otherwise("IN_STORE"),
            "store_name": F.when(is_online, "Online Store").otherwise(F.concat_ws(" - ", state, country)),
            "country": country,
            "state": state,
            "square_meters": sqm,
            "store_size_tier": F.when(is_online, "ONLINE")                                 # BR-10
                                .when(sqm < 500, "SMALL")
                                .when(sqm < 1500, "MEDIUM")
                                .when(sqm >= 1500, "LARGE"),
            "is_deleted": F.coalesce(F.col("is_deleted"), F.lit(False)),
        })

        # Store Online của 2 nguồn trùng store_id -> giữ 1 dòng mới nhất, tránh MERGE lỗi nhiều dòng nguồn khớp 1 dòng đích
        w = Window.partitionBy("store_id").orderBy(F.col("updated_at").desc_nulls_last(), F.col("_ingested_at").desc())
        return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
