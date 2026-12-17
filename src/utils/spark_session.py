import os

from pyspark.sql import SparkSession

from src.utils.storage_config import StorageConfig


def create_spark_session(app_name="NexusLake"):
    settings = StorageConfig.from_env()

    if not settings.is_local:
        raise RuntimeError(
            "AWS Iceberg writes require a cloud-safe catalog. "
            "The current Hadoop catalog is local-only."
        )

    packages = (
        "org.apache.iceberg:"
        "iceberg-spark-runtime-3.5_2.12:1.8.1,"
        "org.apache.hadoop:hadoop-aws:3.3.4"
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config(
            "spark.driver.memory",
            os.getenv("SPARK_DRIVER_MEMORY", "3g"),
        )
        .config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"),
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", packages)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.nexuslake",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(
            "spark.sql.catalog.nexuslake.type",
            "hadoop",
        )
        .config(
            "spark.sql.catalog.nexuslake.warehouse",
            f"s3a://{settings.bucket}/warehouse",
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            settings.endpoint,
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            settings.access_key,
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            settings.secret_key,
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true",
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(settings.endpoint.startswith("https://")).lower(),
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    return spark
