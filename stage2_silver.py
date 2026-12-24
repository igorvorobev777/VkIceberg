from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, BooleanType
from spark_config import get_spark

spark = get_spark("Stage2_Silver")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")

df = (
    spark.table("lakehouse.bronze.vacancies_raw")
    .filter(F.lower(F.col("role")).contains("devops"))
    .withColumn("published_at", F.to_timestamp("published_at"))
    .withColumn("snapshot_date", F.to_date("snapshot_date"))
    .withColumn("salary_from", F.col("salary_from").cast(DoubleType()))
    .withColumn("salary_to", F.col("salary_to").cast(DoubleType()))
    .withColumn("currency", F.upper(F.trim("currency")))
    .withColumn("gross", F.lower(F.trim("gross")).cast(BooleanType()))
    .withColumn(
        "skills",
        F.array_sort(
            F.array_distinct(
                F.filter(
                    F.transform(
                        F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"),
                        lambda s: F.lower(F.trim(s)),
                    ),
                    lambda s: s != "",
                )
            )
        ),
    )
    .withColumn(
        "salary_base",
        F.when(
            F.col("currency").isin("RUR", "RUB"),
            F.when(
                F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull(),
                (F.col("salary_from") + F.col("salary_to")) / 2.0,
            ).otherwise(F.coalesce(F.col("salary_from"), F.col("salary_to"))),
        ),
    )
    .withColumn(
        "salary_net",
        F.when(
            F.col("salary_base").isNotNull(),
            F.when(F.col("gross") == True, F.round(F.col("salary_base") * 0.87, 2))
            .otherwise(F.round(F.col("salary_base"), 2)),
        ),
    )
)

# Проверка 1: наличие обязательных полей (vacancy_id, name, published_at).
dq_missing = df.filter(
    F.col("vacancy_id").isNull() | F.col("name").isNull() | F.col("published_at").isNull()
).count()

# Проверка 2: дата публикации не из будущего.
dq_future_date = df.filter(F.col("published_at") > F.current_timestamp()).count()

# Проверка 3: зарплата на руки в диапазоне 10000 – 2000000 руб. и salary_from <= salary_to.
dq_bad_salary = df.filter(
    F.col("salary_net").isNotNull()
    & (
        (F.col("salary_net") < 10_000)
        | (F.col("salary_net") > 2_000_000)
        | (
            F.col("salary_from").isNotNull()
            & F.col("salary_to").isNotNull()
            & (F.col("salary_from") > F.col("salary_to"))
        )
    )
).count()

# Проверка 4: корректность преобразования навыков.
dq_bad_skills = df.filter(
    ((F.trim(F.coalesce(F.col("key_skills"), F.lit(""))) != "") & (F.size("skills") == 0))
    | F.array_contains("skills", "")
    | (F.size("skills") != F.size(F.array_distinct("skills")))
).count()

print(f"DQ-1 missing required: {dq_missing}")
print(f"DQ-2 future date:      {dq_future_date}")
print(f"DQ-3 salary anomalies: {dq_bad_salary}")
print(f"DQ-4 bad skills:       {dq_bad_skills}")

silver_df = (
    df.filter(
        F.col("vacancy_id").isNotNull()
        & F.col("name").isNotNull()
        & F.col("published_at").isNotNull()
        & (F.col("published_at") <= F.current_timestamp())
    )
    .withColumn(
        "salary_net",
        F.when(
            (F.col("salary_net") >= 10_000)
            & (F.col("salary_net") <= 2_000_000)
            & (
                F.col("salary_from").isNull()
                | F.col("salary_to").isNull()
                | (F.col("salary_from") <= F.col("salary_to"))
            ),
            F.col("salary_net"),
        ),
    )
    .drop("salary_base", "key_skills")
)

(
    silver_df.writeTo("lakehouse.silver.vacancies_clean")
    .using("iceberg")
    .partitionedBy(F.months("published_at"))
    .tableProperty("write.format.default", "parquet")
    .createOrReplace()
)

print("Silver rows:", spark.table("lakehouse.silver.vacancies_clean").count())
spark.sql("""
    SELECT partition, record_count, file_count
    FROM lakehouse.silver.vacancies_clean.partitions
    ORDER BY partition
""").show(50, truncate=False)

spark.stop()