"""
=====================================================================
CHẠY MỘT FILE SPARK SQL TRÊN LAKEHOUSE (dùng cho runbook xử lý lại)
=====================================================================
Đọc file .sql, tách các câu bằng dòng chỉ có "---", chạy lần lượt bằng Spark và in kết quả.
Dùng cho các lệnh GHI mà Superset (chỉ đọc) không làm được: DELETE theo lô, lùi snapshot
(CALL lakehouse.system.rollback_to_snapshot), xem snapshot của bảng.

Lỗi ở câu nào thì dừng ngay ở câu đó (các câu trước đã chạy xong, xem kết quả in ra).

Ví dụ file lui_lo.sql:
    SELECT snapshot_id, committed_at FROM lakehouse.silver.sales.snapshots ORDER BY committed_at DESC LIMIT 3
    ---
    CALL lakehouse.system.rollback_to_snapshot('silver.sales', 2227811559560115444)

Cách chạy (từ thư mục gốc repo; cần postgres, minio, iceberg-rest, airflow-scheduler đang chạy):
    docker cp infrastructure/scripts/chay_spark_sql.py airflow-scheduler:/tmp/chay_spark_sql.py
    docker cp lui_lo.sql airflow-scheduler:/tmp/lui_lo.sql
    docker exec airflow-scheduler spark-submit --master "local[2]" /tmp/chay_spark_sql.py /tmp/lui_lo.sql

Giờ trong Spark là UTC (vd etl_run_log.started_at 15:49 = 22:49 giờ Việt Nam).
=====================================================================
"""
import sys

from pyspark.sql import SparkSession


def doc_cac_cau(duong_dan: str) -> list[str]:
    """Tách file thành các câu SQL, bỏ câu rỗng. Vd "A\\n---\\nB" -> ["A", "B"]."""
    noi_dung = open(duong_dan, encoding="utf-8").read()
    return [cau.strip() for cau in noi_dung.split("\n---\n") if cau.strip()]


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Cach dung: spark-submit chay_spark_sql.py <file.sql>")

    spark = SparkSession.builder.appName("chay_spark_sql").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    for cau in doc_cac_cau(sys.argv[1]):
        print(">>>", " ".join(cau.split()), flush=True)
        ket_qua = spark.sql(cau)
        if ket_qua.columns:  # câu có trả kết quả (SELECT, CALL) thì in ra
            ket_qua.show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
