from pyspark.sql import SparkSession

from common.logger import get_logger

logger = get_logger(__name__)


def get_spark_session(app_name: str) -> SparkSession:
    """Khởi tạo hoặc tái sử dụng SparkSession cho job.

    Cấu hình Iceberg / S3 / Oracle JDBC được spark-submit tự nạp từ
    infrastructure/spark/conf/spark-defaults.conf (qua SPARK_CONF_DIR).
    """
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"SparkSession '{app_name}' (master={spark.sparkContext.master})")
    return spark
