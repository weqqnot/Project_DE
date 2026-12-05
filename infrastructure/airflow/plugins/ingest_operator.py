"""Task Airflow dùng cho các job nạp Bronze."""

from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


class IngestOperator(SparkSubmitOperator):
    """Giống SparkSubmitOperator, nhưng job kết thúc với mã 99 (không có dữ liệu mới) thì task là Skipped."""

    def execute(self, context):
        try:
            super().execute(context)
        except AirflowException as error:
            if "Error code is: 99" not in str(error):
                raise
            raise AirflowSkipException("Không có dữ liệu mới")
