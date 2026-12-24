from spark_config import get_spark

spark = get_spark("Stage1_Bronze")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")

raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv("/home/jovyan/work/data/it_vacancies_2024.csv")
)

(
    raw_df.writeTo("lakehouse.bronze.vacancies_raw")
    .using("iceberg")
    .tableProperty("write.format.default", "parquet")
    .createOrReplace()
)

bronze_df = spark.table("lakehouse.bronze.vacancies_raw")
print("Rows:", bronze_df.count())
bronze_df.printSchema()

spark.stop()