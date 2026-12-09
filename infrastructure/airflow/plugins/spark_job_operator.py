"""Task Airflow chạy một job Spark (Bronze, Silver, Gold), hiểu mã thoát riêng của job.

Job Spark báo kết quả cho Airflow bằng mã thoát của spark-submit:
    0   thành công                                     -> task Success
    99  không có dữ liệu mới (chỉ Bronze dùng)          -> task Skipped
    3   kiểm tra DQ không đạt (Silver, Gold)           -> task Failed ngay, KHÔNG thử lại
    khác (vd 1: mất kết nối, hết bộ nhớ...)           -> task Failed, Airflow thử lại theo retries

Vì sao lỗi DQ không thử lại: bảng đã được trả về snapshot cũ nên mốc nạp cũng lùi về như cũ;
chạy lại sẽ đọc đúng lô dữ liệu đó, kiểm tra bằng đúng luật đó và lỗi y hệt.

Các mã này khai báo trong job: NO_NEW_DATA_EXIT_CODE (src/ingestion/bronze_ingestor.py),
DQ_FAILED_EXIT_CODE (src/common/dq_audit.py). Đổi ở đó thì đổi cả ở đây.
"""

import re

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

NO_NEW_DATA_EXIT_CODE = 99
DQ_FAILED_EXIT_CODE = 3

# SparkSubmitHook báo lỗi dạng: "Cannot execute: spark-submit ... Error code is: 3."
_EXIT_CODE = re.compile(r"Error code is: (\d+)")


class SparkJobOperator(SparkSubmitOperator):
    """Giống SparkSubmitOperator, thêm: mã 99 -> Skipped, mã 3 -> Failed không thử lại."""

    def execute(self, context):
        try:
            # Gọi hàm gốc chưa bọc của lớp cha. Gọi super().execute() thì Airflow 2.9 in cảnh báo
            # "execute cannot be called outside TaskInstance!" (DO-01, docs/platform/ban-giao/dataops-2026-12-08.md mục 2)
            SparkSubmitOperator.execute.__wrapped__(self, context)
        except AirflowException as error:
            exit_code = _exit_code(error)
            if exit_code == NO_NEW_DATA_EXIT_CODE:
                raise AirflowSkipException("Không có dữ liệu mới") from error
            if exit_code == DQ_FAILED_EXIT_CODE:
                raise AirflowFailException(
                    "Kiểm tra DQ không đạt, không thử lại (chạy lại vẫn lỗi). Xem audit.dq_check_results"
                ) from error
            raise


def _exit_code(error: AirflowException) -> int | None:
    """Lấy mã thoát của spark-submit từ thông báo lỗi. Vd '... Error code is: 3.' -> 3."""
    match = _EXIT_CODE.search(str(error))
    return int(match.group(1)) if match else None
