"""Khởi tạo SparkSession cho job."""
from pyspark.sql import SparkSession

from common.logger import get_logger

logger = get_logger(__name__)


def get_spark_session(app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"SparkSession '{app_name}' (master={spark.sparkContext.master})")
    return spark
