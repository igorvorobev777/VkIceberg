from pyspark.sql import functions as F
from spark_config import get_spark

spark = get_spark("Stage5_Snapshots")

gold_v2 = spark.sql("""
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
            WHEN COUNT(salary_net) >= 10 THEN ROUND(percentile(salary_net, 0.5), 2)
            ELSE NULL
        END AS median_salary_net
    FROM stacks
    GROUP BY stack_size, skill_stack
""")

gold_v2.writeTo("lakehouse.gold.skill_stacks_salary").overwrite(F.lit(True))

print("Snapshots history")
spark.sql("""
    SELECT committed_at, snapshot_id, parent_id, operation, summary['total-records'] AS total_records
    FROM lakehouse.gold.skill_stacks_salary.snapshots
    ORDER BY committed_at
""").show(truncate=False)

print("Comparison: hw3 (threshold 30) vs current (threshold 10)")
spark.sql("""
    SELECT
        cur.stack_size,
        COUNT(*) AS total_stacks,
        COUNT(old.median_salary_net) AS with_median_hw3,
        COUNT(cur.median_salary_net) AS with_median_new,
        COUNT(cur.median_salary_net) - COUNT(old.median_salary_net) AS added_medians
    FROM lakehouse.gold.skill_stacks_salary AS cur
    JOIN lakehouse.gold.skill_stacks_salary VERSION AS OF 'hw3' AS old
      ON cur.stack_size = old.stack_size
     AND cur.skill_stack = old.skill_stack
    GROUP BY cur.stack_size
    ORDER BY cur.stack_size
""").show()

print("Top 10 newly appeared medians (threshold 10)")
spark.sql("""
    SELECT
        cur.stack_size,
        cur.skill_stack,
        cur.vacancies_count,
        cur.salary_vacancies_count,
        old.median_salary_net AS median_hw3,
        cur.median_salary_net AS median_new
    FROM lakehouse.gold.skill_stacks_salary AS cur
    JOIN lakehouse.gold.skill_stacks_salary VERSION AS OF 'hw3' AS old
      ON cur.stack_size = old.stack_size
     AND cur.skill_stack = old.skill_stack
    WHERE old.median_salary_net IS NULL
      AND cur.median_salary_net IS NOT NULL
    ORDER BY cur.median_salary_net DESC, cur.salary_vacancies_count DESC
    LIMIT 10
""").show(10, truncate=False)

spark.stop()