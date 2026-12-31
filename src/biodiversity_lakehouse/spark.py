from pyspark.sql import SparkSession

from .config import Settings, get_settings

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"
AWS_SDK = "com.amazonaws:aws-java-sdk-bundle:1.12.262"


def build_spark(app_name: str = "biodiversity-lakehouse", settings: Settings | None = None):
    """Build a local[*] SparkSession configured for Apache Iceberg (Hadoop catalog) on MinIO."""
    s = settings or get_settings()
    return (
        SparkSession.builder.appName(app_name)
        .master(f"local[{s.spark_cores}]")
        .config("spark.driver.memory", s.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(max(s.spark_cores * 2, 8)))
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
        .config("spark.jars.packages", f"{ICEBERG},{HADOOP_AWS},{AWS_SDK}")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Museum specimens predate 1582; read dates using the proleptic Gregorian calendar
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
        # Iceberg catalog `lake` backed by s3a://warehouse/
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", s.warehouse_path)
        # S3A connection to MinIO
        .config("spark.hadoop.fs.s3a.endpoint", s.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", s.minio_root_user)
        .config("spark.hadoop.fs.s3a.secret.key", s.minio_root_password)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
