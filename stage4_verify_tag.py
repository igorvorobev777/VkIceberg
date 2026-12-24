from spark_config import get_spark

spark = get_spark("Stage4_Verify_Tag")

for size in (1, 2, 3):
    print(f"TOP 10 by vacancies (stack_size={size})")
    spark.sql(f"""
        SELECT skill_stack, vacancies_count, salary_vacancies_count, median_salary_net
        FROM lakehouse.gold.skill_stacks_salary
        WHERE stack_size = {size}
        ORDER BY vacancies_count DESC, skill_stack ASC
        LIMIT 10
    """).show(10, truncate=False)

    print(f"=== TOP-10 by median_salary_net (stack_size={size}) ===")
    spark.sql(f"""
        SELECT skill_stack, vacancies_count, salary_vacancies_count, median_salary_net
        FROM lakehouse.gold.skill_stacks_salary
        WHERE stack_size = {size} AND median_salary_net IS NOT NULL
        ORDER BY median_salary_net DESC, vacancies_count DESC
        LIMIT 10
    """).show(10, truncate=False)

spark.sql("ALTER TABLE lakehouse.gold.skill_stacks_salary CREATE OR REPLACE TAG hw3")
spark.sql("SELECT * FROM lakehouse.gold.skill_stacks_salary.refs").show(truncate=False)

spark.stop()