import os

from pyspark.sql import SparkSession


MINIO_BUCKET = "s3a://lake"
HISTORY_LOCAL_PATH = os.getenv("SAHLPAY_HISTORY_LOCAL", "/data/history/transactions_history.jsonl")
HISTORY_BRONZE_PATH = os.getenv(
    "SAHLPAY_HISTORY_URI",
    f"{MINIO_BUCKET}/bronze/history/transactions_history.jsonl",
)
MERCHANTS_LOCAL_PATH = "/data/history/merchants.json"
MERCHANTS_BRONZE_PATH = f"{MINIO_BUCKET}/bronze/reference/merchants.json"
SILVER_HISTORY_PATH = f"{MINIO_BUCKET}/silver/transactions_history/"


def create_spark_session(app_name, enable_delta=False, max_cores=None):
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "jupyter"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "7078")
        .config("spark.blockManager.port", "7079")
        .config("spark.ui.port", "4040")
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.getenv("MINIO_ENDPOINT", "http://host.docker.internal:9000"),
        )
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )
    if max_cores is not None:
        builder = builder.config("spark.cores.max", str(max_cores))
    if enable_delta:
        builder = (
            builder.config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension",
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config(
                "spark.delta.logStore.class",
                "io.delta.storage.S3SingleDriverLogStore",
            )
        )
    return builder.getOrCreate()


def publish_local_file(spark, local_path, destination_path):
    if not os.path.isfile(local_path):
        return

    source = spark._jvm.org.apache.hadoop.fs.Path(local_path)
    destination = spark._jvm.org.apache.hadoop.fs.Path(destination_path)
    configuration = spark.sparkContext._jsc.hadoopConfiguration()
    local_fs = spark._jvm.org.apache.hadoop.fs.FileSystem.getLocal(configuration)
    destination_fs = destination.getFileSystem(configuration)
    spark._jvm.org.apache.hadoop.fs.FileUtil.copy(
        local_fs,
        source,
        destination_fs,
        destination,
        False,
        True,
        configuration,
    )


def ensure_local_file_available(spark, local_path, destination_path, description):
    publish_local_file(spark, local_path, destination_path)
    path = spark._jvm.org.apache.hadoop.fs.Path(destination_path)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(path):
        raise FileNotFoundError(
            f"{description} introuvable localement ({local_path}) ou dans MinIO "
            f"({destination_path})."
        )


def ensure_history_available(spark):
    ensure_local_file_available(
        spark,
        HISTORY_LOCAL_PATH,
        HISTORY_BRONZE_PATH,
        "Historique",
    )


def ensure_merchants_available(spark):
    ensure_local_file_available(
        spark,
        MERCHANTS_LOCAL_PATH,
        MERCHANTS_BRONZE_PATH,
        "Référentiel commerçants",
    )
