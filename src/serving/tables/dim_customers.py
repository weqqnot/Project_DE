"""lakehouse.gold.dim_customers: SCD1 từ silver.customers (bản hiện tại) + tuổi / nhóm tuổi (BR-13).

Chỉ đọc silver.customers, không phụ thuộc fact_sales, nên chạy cùng các dim khác trước fact_sales.
Vd khách sinh 15/05/1990, chạy Gold ngày 09/12/2026 -> age = 36, age_group = "35-44".
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from serving.gold_runner import BaseGold

# (tuổi tối đa không bao gồm, nhãn) — tuổi >= 65 là "65+", không có ngày sinh là "Unknown"
AGE_BANDS = [(25, "<25"), (35, "25-34"), (45, "35-44"), (55, "45-54"), (65, "55-64")]


class DimCustomers(BaseGold):
    def build(self, rec: TableRunRecord) -> DataFrame:
        age = F.floor(F.months_between(F.current_date(), "birthday") / 12).cast("int")
        age_group = F.when(age.isNull(), "Unknown")
        for upper, label in AGE_BANDS:
            age_group = age_group.when(age < upper, label)

        return self.read_current("silver.customers").select(
            "customer_id", "customer_code", "gender", "name", "city", "state_code", "state", "zip_code",
            "country", "continent", "birthday",
            age.alias("age"),
            age_group.otherwise("65+").alias("age_group"),
            "is_deleted", "_source_system",
        )
