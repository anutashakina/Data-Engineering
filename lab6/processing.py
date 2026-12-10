from pyspark.sql import functions as F
from pyspark.sql import Window

from src.skill_counts import ROLE, TITLE_PATTERN
from .salary import RUBLE, attach_fx, to_net


def variant_condition():
    return (F.col("role") == ROLE) & F.col("name").rlike("(?iu)" + TITLE_PATTERN)


def clean(bronze, as_of):
    source = bronze.where(variant_condition())
    parsed = source.withColumns({
        "publication_date": F.expr("try_cast(published_at as date)"),
        "snapshot_date": F.expr("try_cast(snapshot_date as date)"),
        "employer_id": F.expr("try_cast(employer_id as bigint)"),
        "_salary_from": F.expr("try_cast(nullif(trim(salary_from), '') as double)"),
        "_salary_to": F.expr("try_cast(nullif(trim(salary_to), '') as double)"),
        "_gross": F.expr("try_cast(gross as boolean)"),
        "skills": F.expr(
            r"array_sort(array_distinct(filter(transform(split(key_skills, ';'), "
            r"s -> regexp_replace(s, r'^[ \t\r\n]+|[ \t\r\n]+$', '')), s -> s <> '')))"
        ),
    })
    parsed = attach_fx(parsed)
    low, high = F.col("_salary_from"), F.col("_salary_to")
    salary_advertised = (F.trim("salary_from") != "") | (F.trim("salary_to") != "")
    valid_bounds = (
        ((F.trim("salary_from") == "") | (low.isNotNull() & ~F.isnan(low) & (low > 0) & (low < float("inf"))))
        & ((F.trim("salary_to") == "") | (high.isNotNull() & ~F.isnan(high) & (high > 0) & (high < float("inf"))))
        & (low.isNull() | high.isNull() | (low <= high))
    )
    midpoint = F.coalesce((low + high) / 2.0, low, high)
    required = (F.trim("source") != "") & (F.trim("vacancy_id") != "") & (F.trim("name") != "")
    valid_date = F.col("publication_date").isNotNull() & F.col("publication_date").between("1900-01-01", as_of)
    skills = F.col("skills")
    usable_pay = valid_bounds & F.col("_gross").isNotNull() & F.col("rubles_per_unit").isNotNull()
    parsed = parsed.withColumn("_net_calc", F.when(
        salary_advertised & usable_pay,
        to_net(midpoint * F.col("rubles_per_unit"), F.col("_gross"), F.col("publication_date")),
    ))
    in_range = F.col("_net_calc").between(10_000, 2_000_000)
    checks = {
        # A missing source, vacancy ID or title prevents matching a row to a real vacancy.
        "missing_required": ~F.coalesce(required, F.lit(False)),
        # An unparseable or future publication date cannot form a trusted monthly partition.
        "invalid_publication_date": ~valid_date,
        # Empty lists are legitimate. Null, empty or duplicate elements indicate cleaning failures.
        "invalid_skills": skills.isNull() | F.exists(skills, lambda s: s.isNull() | (s == ""))
        | (F.size(skills) != F.size(F.array_distinct(skills))),
        # Nonpositive, inverted, nonfinite or malformed bounds cannot describe a salary range.
        "invalid_salary_bounds": salary_advertised & ~valid_bounds,
        # Unclear gross/net or an unavailable FX rate would make the ruble estimate ambiguous.
        "unknown_salary_basis": salary_advertised & (F.col("_gross").isNull() | F.col("rubles_per_unit").isNull()),
        # Extreme pay values can be unit/input errors. Keep the vacancy for skill frequencies.
        "salary_out_of_range": F.col("_net_calc").isNotNull() & ~in_range,
    }
    counts = parsed.agg(
        F.count("*").alias("variant_rows"),
        *(F.count(F.when(condition, 1)).alias(name) for name, condition in checks.items()),
        F.count(F.when(salary_advertised, 1)).alias("salary_advertised"),
    ).first().asDict()
    good = parsed.where(required & valid_date & ~checks["invalid_skills"])
    clean_rows = good.select(
        "publication_date", "source", "vacancy_id", "name", "role", "snapshot_date", "area", "employer_id",
        "currency", "skills", F.col("_salary_from").alias("salary_from"), F.col("_salary_to").alias("salary_to"),
        F.col("_gross").alias("gross"), "rubles_per_unit",
        F.when(in_range, F.col("_net_calc")).alias("salary_net_rub"),
        F.when(salary_advertised & valid_bounds & F.col("currency").isin(*RUBLE) & (F.lower("gross") == "false"),
               midpoint).alias("salary_hw3_net_rub"),
    )
    return clean_rows, counts


def calculate_stacks(silver):
    # Skills are sorted and distinct, so each increasing index tuple appears once per vacancy.
    expressions = (
        "transform(skills, x -> array(x))",
        """flatten(transform(skills, (x, i) ->
            transform(slice(skills, i + 2, size(skills) - i - 1), y -> array(x, y))))""",
        """flatten(flatten(transform(skills, (x, i) ->
            transform(slice(skills, i + 2, size(skills) - i - 1), (y, j) ->
                transform(slice(skills, i + j + 3, size(skills) - i - j - 2), z -> array(x, y, z))))))""",
    )
    expanded = silver.select(
        "salary_net_rub", "salary_hw3_net_rub",
        F.explode(F.concat(*(F.expr(expr) for expr in expressions))).alias("skills"),
    )
    return expanded.groupBy("skills").agg(
        F.count("*").alias("vacancies"),
        F.count("salary_net_rub").alias("salary_count"),
        F.median("salary_net_rub").alias("median"),
        F.count("salary_hw3_net_rub").alias("hw3_salary_count"),
        F.median("salary_hw3_net_rub").alias("hw3_median"),
    ).withColumn("size", F.size("skills"))


def gold_version(stacks, minimum):
    return stacks.select(
        "size", "skills", "vacancies", "salary_count",
        F.when(F.col("salary_count") >= minimum, F.col("median")).alias("median_net_rub"),
    )


def top_stacks(stacks):
    order = Window.partitionBy("size").orderBy(F.desc("vacancies"), F.asc("skills"))
    return stacks.withColumn("rank", F.row_number().over(order)).where("rank <= 10").orderBy("size", "rank")
