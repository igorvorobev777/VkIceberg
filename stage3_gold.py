from spark_config import get_spark

spark = get_spark("Stage3_Gold")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

gold_df = spark.sql("""
    WITH base AS (
        SELECT salary_net, skills, size(skills) AS n
        FROM lakehouse.silver.vacancies_clean
        WHERE size(skills) > 0
    ),
    stacks AS (
        SELECT 1 AS stack_size, skill AS skill_stack, salary_net
        FROM base
        LATERAL VIEW explode(skills) t AS skill

        UNION ALL

        SELECT 2 AS stack_size, concat(skills[i], '; ', skills[j]) AS skill_stack, salary_net
        FROM base
        LATERAL VIEW explode(sequence(0, n - 2)) t1 AS i
        LATERAL VIEW explode(sequence(i + 1, n - 1)) t2 AS j
        WHERE n >= 2

        UNION ALL

        SELECT 3 AS stack_size, concat(skills[i], '; ', skills[j], '; ', skills[k]) AS skill_stack, salary_net
        FROM base
        LATERAL VIEW explode(sequence(0, n - 3)) t1 AS i
        LATERAL VIEW explode(sequence(i + 1, n - 2)) t2 AS j
        LATERAL VIEW explode(sequence(j + 1, n - 1)) t3 AS k
        WHERE n >= 3
    )
    SELECT
        stack_size,
        skill_stack,
        COUNT(*) AS vacancies_count,
        COUNT(salary_net) AS salary_vacancies_count,
        CASE
            WHEN COUNT(salary_net) >= 30 THEN ROUND(percentile(salary_net, 0.5), 2)
            ELSE NULL
        END AS median_salary_net
    FROM stacks
    GROUP BY stack_size, skill_stack
""")

(
    gold_df.writeTo("lakehouse.gold.skill_stacks_salary")
    .using("iceberg")
    .tableProperty("write.format.default", "parquet")
    .createOrReplace()
)

spark.sql("""
    SELECT
        stack_size,
        COUNT(*) AS total_stacks,
        COUNT(median_salary_net) AS stacks_with_median
    FROM lakehouse.gold.skill_stacks_salary
    GROUP BY stack_size
    ORDER BY stack_size
""").show()

spark.stop()