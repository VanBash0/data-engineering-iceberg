-- Run against the Spark temporary view skill_stack_rows created by pipeline.py.
-- Replace :median_threshold with 5 for hw3, 30 for the assignment baseline,
-- or 10 for the requested new version.
SELECT
    CAST(stack_type AS INT) AS stack_type,
    stack_label,
    COUNT(DISTINCT vacancy_id) AS vacancy_count,
    COUNT(salary_net_rub) AS salary_count,
    CASE
        WHEN COUNT(salary_net_rub) >= :median_threshold
        THEN percentile(salary_net_rub, 0.5)
        ELSE CAST(NULL AS DOUBLE)
    END AS median_net_rub
FROM skill_stack_rows
GROUP BY stack_type, stack_label;
