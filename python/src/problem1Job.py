"""
Batch analytics job over an event dataset.

Computes per-category summary statistics including a scalable median value
for each category key.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def analytics_job(df: DataFrame) -> DataFrame:
    """
    Per-category summary: count, total, and scalable median value.

    Replaced the memory-crashing collect_list approach with Spark's native 
    percentile_approx to calculate the median in a distributed way.
    """
    return (
        df.groupBy("key")
          .agg(
              F.count("*").alias("cnt"),
              F.sum("value").alias("total"),
              F.percentile_approx("value", 0.5).alias("median_value"),
          )
          .orderBy(F.col("cnt").desc())
    )