from pyspark.sql import SparkSession

WAREHOUSE_DIR = "/home/jovyan/work/warehouse"
CATALOG_DB = f"{WAREHOUSE_DIR}/catalog.db"


def get_spark(app_name: str = "HW5_Iceberg") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,"
            "org.xerial:sqlite-jdbc:3.47.1.0",
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.lakehouse.uri", f"jdbc:sqlite:{CATALOG_DB}")
        .config("spark.sql.catalog.lakehouse.warehouse", WAREHOUSE_DIR)
        .config("spark.sql.defaultCatalog", "lakehouse")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark